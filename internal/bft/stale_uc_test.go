package bft

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"github.com/unicitynetwork/bft-core/network/protocol/certification"
	"github.com/unicitynetwork/bft-go-base/types"

	"github.com/unicitynetwork/aggregator-go/internal/config"
	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/metrics"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// A root that lags behind answers with a certificate older than the held one. It is refused as
// before, but it is routine: nothing is logged at ERROR, the held UC, the proposed block and the
// round manager are untouched, and it is counted. Real sequence faults stay errors.
func TestBFTClientStaleUCIsIgnoredNotAFault(t *testing.T) {
	root := bytes.Repeat([]byte{0x10}, api.SiblingSize)
	t0 := time.Unix(1_700_000_000, 0)

	type fixture struct {
		c        *BFTClientImpl
		out      *bytes.Buffer
		rm       *stubRoundManager
		held     *types.UnicityCertificate
		proposed *models.Block
	}
	setup := func() *fixture {
		f := &fixture{out: &bytes.Buffer{}, rm: &stubRoundManager{committedRoot: root}}
		f.c = &BFTClientImpl{
			logger:       &logger.Logger{Logger: slog.New(slog.NewJSONHandler(f.out, &slog.HandlerOptions{Level: slog.LevelDebug}))},
			roundManager: f.rm,
			conf:         &config.BFTConfig{},
		}
		f.c.status.Store(normal)
		f.held = testUnicityCertificate(11, 21, root, nil)
		f.c.luc.Store(f.held)
		f.c.lastRootRound.Store(21)
		f.c.nextExpectedRound.Store(12)
		f.c.lastCertResponseTime.Store(t0.UnixMilli())
		f.proposed = models.NewBlock(api.NewBigIntFromUint64(12), "unicity", 0, "1.0", "mainnet", api.NewHexBytes(bytes.Repeat([]byte{0x20}, api.SiblingSize)), api.NewHexBytes(root), nil, testSealTimestamp)
		f.c.proposedBlock = f.proposed
		return f
	}
	answer := func(f *fixture, uc *types.UnicityCertificate) error {
		err := f.c.handleUnicityCertificate(t.Context(), uc, &certification.TechnicalRecord{Round: 12, Epoch: 1})
		if err != nil {
			f.c.logResponseError(t.Context(), "CertificationResponseV3", err)
		}
		return err
	}
	untouched := func(t *testing.T, f *fixture) {
		require.Same(t, f.held, f.c.luc.Load(), "the held UC")
		require.EqualValues(t, 21, f.c.lastRootRound.Load())
		require.EqualValues(t, 12, f.c.nextExpectedRound.Load())
		require.Same(t, f.proposed, f.c.proposedBlock, "the proposed block")
		require.Zero(t, f.rm.finalizeBlockCallCnt, "no block finalized")
		require.Empty(t, f.rm.startedRounds, "no round started")
		require.Zero(t, f.rm.durableRecoveryCallCnt, "no recovery attempted")
		require.Zero(t, f.rm.durableAbandonCallCnt, "no proposal abandoned")
		require.EqualValues(t, t0.UnixMilli(), f.c.lastCertResponseTime.Load(), "a stale answer is not liveness")
	}
	count := func() float64 {
		return testutil.ToFloat64(metrics.BFTStaleUCTotal.WithLabelValues(types.ShardID{}.String()))
	}

	for name, stale := range map[string]*types.UnicityCertificate{
		"the held partition round re-issued at an earlier root round": testUnicityCertificate(11, 20, root, nil),
		"an older partition round at an older root round":             testUnicityCertificate(10, 19, bytes.Repeat([]byte{0x09}, api.SiblingSize), nil),
	} {
		t.Run(name, func(t *testing.T) {
			f := setup()
			before := count()
			err := answer(f, stale)
			require.ErrorIs(t, err, ErrStaleUC)
			require.ErrorIs(t, err, ErrInvalidUCSequence, "the refusal is unchanged")
			require.NotContains(t, f.out.String(), `"level":"ERROR"`)
			require.Contains(t, f.out.String(), `"level":"DEBUG"`)
			require.Contains(t, f.out.String(), "stale unicity certificate")
			require.Equal(t, before+1, count())
			untouched(t, f)
		})
	}

	t.Run("real sequence faults are still errors", func(t *testing.T) {
		f := setup()
		before := count()
		// an older partition round certified at a LATER root round than the held one: no honest root chain issues it
		err := answer(f, testUnicityCertificate(10, 25, bytes.Repeat([]byte{0x09}, api.SiblingSize), nil))
		require.ErrorIs(t, err, ErrInvalidUCSequence)
		require.NotErrorIs(t, err, ErrStaleUC)
		require.Equal(t, 1, strings.Count(f.out.String(), `"level":"ERROR"`))
		require.Equal(t, before, count())
		// the same partition round with another input record: equivocation, whether it arrives with a later or an EARLIER root round (an older root round alone is not stale)
		for _, rootRound := range []uint64{22, 20} {
			f = setup()
			err = answer(f, testUnicityCertificate(11, rootRound, bytes.Repeat([]byte{0x11}, api.SiblingSize), nil))
			require.ErrorIs(t, err, ErrInvalidUCSequence)
			require.NotErrorIs(t, err, ErrStaleUC, "root round %d", rootRound)
			require.Contains(t, f.out.String(), `"level":"ERROR"`, "root round %d", rootRound)
		}
	})
}

// isStaleUC stands in for the stale class of bft-core's shardnode.ClassifyUC: only a certificate
// already moved past is stale, never a duplicate, a repeat, a successor, an impossible ordering or
// a conflicting input record.
func TestIsStaleUC(t *testing.T) {
	h1 := bytes.Repeat([]byte{0x01}, api.SiblingSize)
	h2 := bytes.Repeat([]byte{0x02}, api.SiblingSize)
	held := testUnicityCertificate(5, 40, h1, nil)

	for _, tc := range []struct {
		name  string
		uc    *types.UnicityCertificate
		stale bool
	}{
		{"same partition round and input record, earlier root round", testUnicityCertificate(5, 38, h1, nil), true},
		{"older partition round, earlier root round", testUnicityCertificate(4, 39, h2, nil), true},
		{"many rounds behind", testUnicityCertificate(1, 2, h2, nil), true},
		{"duplicate: same root round", testUnicityCertificate(5, 40, h1, nil), false},
		{"repeat: same input record, later root round", testUnicityCertificate(5, 44, h1, nil), false},
		{"successor", testUnicityCertificate(6, 41, h2, h1), false},
		{"conflicting input record, earlier root round", testUnicityCertificate(5, 38, h2, nil), false},
		{"older partition round at the same root round", testUnicityCertificate(4, 40, h2, nil), false},
		{"older partition round at a later root round", testUnicityCertificate(4, 41, h2, nil), false},
		{"later partition round at an earlier root round", testUnicityCertificate(6, 39, h2, h1), false},
		{"no input record", &types.UnicityCertificate{UnicitySeal: &types.UnicitySeal{RootChainRoundNumber: 1}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.stale, isStaleUC(held, tc.uc))
		})
	}
	require.False(t, isStaleUC(nil, held), "nothing held yet")
	require.False(t, isStaleUC(&types.UnicityCertificate{UnicitySeal: &types.UnicitySeal{RootChainRoundNumber: 50}}, held), "held certificate without an input record")
}
