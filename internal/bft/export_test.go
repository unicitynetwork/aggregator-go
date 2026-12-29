package bft

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/unicitynetwork/bft-core/network/protocol/certification"
	abcrypto "github.com/unicitynetwork/bft-go-base/crypto"
	"github.com/unicitynetwork/bft-go-base/types"

	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/models"
)

// TestSealTimestamp is the seal timestamp of the certificates delivered by the helpers below.
const TestSealTimestamp = uint64(testSealTimestamp)

// DeliverRepeatAfterDemotion exercises the real UC handler and Stop without a
// P2P session. The external test supplies a round manager backed by storage.
func DeliverRepeatAfterDemotion(t *testing.T, log *logger.Logger, rm RoundManager, block *models.Block, finalizing <-chan struct{}, repeatTime uint64) error {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	height := block.Index.Uint64()
	previous := testUnicityCertificate(height-1, 19, block.PreviousBlockHash, nil)
	held := testUnicityCertificate(height, 20, block.RootHash, block.PreviousBlockHash)
	held.UnicitySeal.Timestamp = block.ReferenceTime
	client := &BFTClientImpl{logger: log, roundManager: rm, proposedBlock: block, msgLoopCancelFn: cancel}
	client.status.Store(normal)
	client.luc.Store(previous)
	result := make(chan error, 1)
	go func() {
		result <- client.handleUnicityCertificate(ctx, held, &certification.TechnicalRecord{Round: height + 1, Epoch: 1})
	}()
	select {
	case <-finalizing:
	case err := <-result:
		t.Fatalf("UC did not reach local finalization: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("UC did not reach local finalization")
	}
	client.Stop()
	require.ErrorIs(t, <-result, context.Canceled)
	require.Same(t, held, client.luc.Load())
	require.Nil(t, client.proposedBlock)

	// A new HA session starts in initializing state and the root replies
	// with the same input record under a newer seal.
	client.status.Store(initializing)
	repeated := testUnicityCertificate(height, 21, block.RootHash, block.PreviousBlockHash)
	repeated.UnicitySeal.Timestamp = repeatTime
	return client.handleUnicityCertificate(t.Context(), repeated, &certification.TechnicalRecord{Round: height + 2, Epoch: 1})
}

// InitializeWithCapturedRequests enters the real UC handler and captures signed
// submissions without sending them to any root.
func InitializeWithCapturedRequests(t *testing.T, log *logger.Logger, rm RoundManager, height, next uint64, root []byte) ([]*certification.BlockCertificationRequest, error) {
	return initializeWithCapturedRequests(t, log, rm, height, next, root, nil)
}

// InitializeRepeatWithCapturedRequests starts with the certificate retained before the timeout.
func InitializeRepeatWithCapturedRequests(t *testing.T, log *logger.Logger, rm RoundManager, height, next uint64, root []byte) ([]*certification.BlockCertificationRequest, error) {
	held := testUnicityCertificate(height, 89, root, nil)
	held.UnicitySeal.Timestamp = testSealTimestamp - 1
	return initializeWithCapturedRequests(t, log, rm, height, next, root, held)
}

func initializeWithCapturedRequests(t *testing.T, log *logger.Logger, rm RoundManager, height, next uint64, root []byte, held *types.UnicityCertificate) ([]*certification.BlockCertificationRequest, error) {
	t.Helper()
	requests, _, err := initializeAndCertify(t, log, rm, height, next, root, held)
	return requests, err
}

// InitializeAndCertifyResent initializes from the certificate of the round height and, when that sends a
// request again, delivers the certificate for it.
func InitializeAndCertifyResent(t *testing.T, log *logger.Logger, rm RoundManager, height uint64, root []byte) ([]*certification.BlockCertificationRequest, error) {
	t.Helper()
	requests, certify, err := initializeAndCertify(t, log, rm, height, height+1, root, nil)
	if err != nil || len(requests) == 0 {
		return requests, err
	}
	return requests, certify(requests[0])
}

func initializeAndCertify(t *testing.T, log *logger.Logger, rm RoundManager, height, next uint64, root []byte, held *types.UnicityCertificate) ([]*certification.BlockCertificationRequest, func(*certification.BlockCertificationRequest) error, error) {
	t.Helper()
	p := newTestPeer(t)
	net, err := NewLibP2PNetwork(t.Context(), p, log, DefaultNetworkOptions)
	require.NoError(t, err)
	signer, err := abcrypto.NewInMemorySecp256K1Signer()
	require.NoError(t, err)
	var requests []*certification.BlockCertificationRequest
	client := &BFTClientImpl{logger: log, roundManager: rm, peer: p, network: net, signer: signer, partitionID: 1}
	client.deliver = func(_ context.Context, req *certification.BlockCertificationRequest, _ *types.UnicityCertificate) error {
		requests = append(requests, req)
		return nil
	}
	client.status.Store(initializing)
	client.luc.Store(held)
	client.lastRootRound.Store(held.GetRootRoundNumber())
	err = client.handleUnicityCertificate(t.Context(), testUnicityCertificate(height, 90, root, nil),
		&certification.TechnicalRecord{Round: next, Epoch: 1})
	certify := func(req *certification.BlockCertificationRequest) error {
		uc := testUnicityCertificate(req.InputRecord.RoundNumber, 91, req.InputRecord.Hash, req.InputRecord.PreviousHash)
		uc.InputRecord.Timestamp = req.InputRecord.Timestamp
		uc.UnicitySeal.Timestamp = req.InputRecord.Timestamp + 1
		return client.handleUnicityCertificate(t.Context(), uc, &certification.TechnicalRecord{Round: req.InputRecord.RoundNumber + 1, Epoch: 1})
	}
	return requests, certify, err
}
