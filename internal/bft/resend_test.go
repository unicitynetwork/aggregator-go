package bft

import (
	"bytes"
	"context"
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/unicitynetwork/bft-core/network/protocol/certification"
	"github.com/unicitynetwork/bft-go-base/types"

	"github.com/unicitynetwork/aggregator-go/internal/config"
	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// resendFixture is a client that holds the certificate of round 11 (root round 21) and has sent the request
// of round 12 at the time of clock.
type resendFixture struct {
	*BFTClientImpl
	t         *testing.T
	clock     time.Time
	request   *certification.BlockCertificationRequest
	delivered []*certification.BlockCertificationRequest
	err       error // of the deliveries
}

var (
	resendRoot     = bytes.Repeat([]byte{0x10}, api.SiblingSize)
	resendProposal = bytes.Repeat([]byte{0x20}, api.SiblingSize)
)

func newResendFixture(t *testing.T) *resendFixture {
	log, err := logger.New("error", "json", "", false)
	require.NoError(t, err)
	f := &resendFixture{t: t, clock: time.Unix(1_700_000_000, 0)}
	f.BFTClientImpl = &BFTClientImpl{
		logger: log, conf: &config.BFTConfig{ResendCertificationRequest: true},
		roundManager: &stubRoundManager{committedRoot: resendRoot, committedBlock: api.NewBigInt(big.NewInt(11))},
	}
	f.now = func() time.Time { return f.clock }
	f.deliver = func(_ context.Context, req *certification.BlockCertificationRequest, _ *types.UnicityCertificate) error {
		f.delivered = append(f.delivered, req)
		return f.err
	}
	f.status.Store(normal)
	f.luc.Store(testUnicityCertificate(11, 21, resendRoot, nil))
	f.lastRootRound.Store(21)
	f.nextExpectedRound.Store(12)
	f.proposedBlock = models.NewBlock(api.NewBigIntFromUint64(12), "unicity", 0, "1.0", "mainnet", resendProposal, resendRoot, nil, testSealTimestamp)
	// The client of the fixture has no signer: a resend that signed the request again would fail.
	f.request = &certification.BlockCertificationRequest{InputRecord: &types.InputRecord{Version: 1, RoundNumber: 12}, Signature: []byte("signature")}
	f.sentRequest = &sentRequest{block: f.proposedBlock, req: f.request, sentAt: f.clock}
	return f
}

// answer handles the certificate the client holds, as the root chain repeats it after a handshake.
func (f *resendFixture) answer(waitsFor uint64) {
	f.t.Helper()
	require.NoError(f.t, f.handleUnicityCertificate(f.t.Context(), testUnicityCertificate(11, 21, resendRoot, nil),
		&certification.TechnicalRecord{Round: waitsFor, Epoch: 1}))
}

func TestOutstandingRequestIsResentUnchangedAndBounded(t *testing.T) {
	f := newResendFixture(t)
	f.clock = f.clock.Add(maxResendInterval - time.Millisecond)
	f.answer(12)
	require.Empty(t, f.delivered, "the request is too young to be lost")

	f.clock = f.clock.Add(time.Millisecond)
	f.answer(12)
	f.answer(12)
	require.Len(t, f.delivered, 1, "at most one delivery per interval")

	for range maxRequestResends + 5 {
		f.clock = f.clock.Add(maxResendInterval)
		f.answer(12)
	}
	require.Len(t, f.delivered, maxRequestResends)
	for _, req := range f.delivered {
		require.Same(t, f.request, req, "the request is neither rebuilt nor signed again")
	}
}

func TestFailedResendIsRetried(t *testing.T) {
	f := newResendFixture(t)
	f.err = errors.New("no route")
	for range 2 {
		f.clock = f.clock.Add(maxResendInterval)
		f.answer(12)
	}
	require.Len(t, f.delivered, 2)
}

func TestRequestIsNotResent(t *testing.T) {
	for name, change := range map[string]func(f *resendFixture) (waitsFor uint64){
		"by default": func(f *resendFixture) uint64 { f.conf = &config.BFTConfig{}; return 12 },
		"when the root chain waits for another round": func(f *resendFixture) uint64 { return 13 },
		"when nothing was sent":                       func(f *resendFixture) uint64 { f.sentRequest = nil; return 12 },
		"when the proposal was dropped":               func(f *resendFixture) uint64 { f.proposedBlock = nil; return 12 },
		"when another proposal of the round took its place": func(f *resendFixture) uint64 {
			other := *f.proposedBlock
			f.proposedBlock = &other
			return 12
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newResendFixture(t)
			waitsFor := change(f)
			f.clock = f.clock.Add(time.Minute)
			f.answer(waitsFor)
			require.Empty(t, f.delivered)
		})
	}
}

// A repeat certificate, which has a newer root round, ends the round: its request is stale and is not sent
// again when the root chain repeats that certificate.
func TestRequestIsNotResentAfterARepeatCertificate(t *testing.T) {
	f := newResendFixture(t)
	f.clock = f.clock.Add(time.Minute)
	repeat := func() *types.UnicityCertificate { return testUnicityCertificate(11, 22, resendRoot, nil) }
	for range 2 {
		require.NoError(t, f.handleUnicityCertificate(t.Context(), repeat(), &certification.TechnicalRecord{Round: 12, Epoch: 1}))
	}
	require.EqualValues(t, 22, f.luc.Load().GetRootRoundNumber())
	require.Empty(t, f.delivered)
}

// A shard with a short T2 timeout needs the resend before the root chain times the round out.
func TestResendIntervalFollowsTheT2Timeout(t *testing.T) {
	f := newResendFixture(t)
	f.conf.ShardConf = &types.PartitionDescriptionRecord{T2Timeout: 5 * time.Second}
	f.clock = f.clock.Add(time.Second - time.Millisecond)
	f.answer(12)
	require.Empty(t, f.delivered)
	f.clock = f.clock.Add(time.Millisecond)
	f.answer(12)
	require.Len(t, f.delivered, 1)

	f.conf.ShardConf.T2Timeout = time.Minute
	require.Equal(t, maxResendInterval, f.resendInterval())
	f.conf.NextShardConf = &types.PartitionDescriptionRecord{T2Timeout: 10 * time.Second}
	require.Equal(t, 2*time.Second, f.resendInterval(), "the shard may have switched to the next configuration")
}
