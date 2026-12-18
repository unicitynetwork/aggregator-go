package round

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/unicitynetwork/aggregator-go/internal/config"
	"github.com/unicitynetwork/aggregator-go/internal/ha/state"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	smtbackend "github.com/unicitynetwork/aggregator-go/internal/smt/backend"
	"github.com/unicitynetwork/aggregator-go/internal/storage/interfaces"
	"github.com/unicitynetwork/aggregator-go/internal/testutil"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

func TestMongoCommitmentReplaysAfterAbandonedProposal(t *testing.T) {
	ctx := t.Context()
	storage := testutil.SetupTestStorage(t, config.Config{Database: config.DatabaseConfig{ConnectTimeout: 30 * time.Second}})
	queue := storage.CommitmentQueue()
	commitment := testutil.CreateTestCertificationRequest(t, "abandoned_replay")
	require.NoError(t, queue.Store(ctx, commitment))

	rm := newStatusRM(t)
	rm.storage = storage
	rm.commitmentQueue = queue
	rm.config = &config.Config{}
	rm.commitmentStream = make(chan *models.CertificationRequest, 128)
	prefetchCtx, stopPrefetch := context.WithCancel(ctx)
	t.Cleanup(stopPrefetch)
	done := make(chan struct{})
	go func() {
		defer close(done)
		rm.commitmentPrefetcher(prefetchCtx)
	}()
	delivered := make([]*models.CertificationRequest, 0, 2)
	for len(delivered) < 2 {
		select {
		case c := <-rm.commitmentStream:
			delivered = append(delivered, c)
		case <-time.After(5 * time.Second):
			stopPrefetch()
			<-done
			t.Fatal("Mongo prefetcher did not redeliver the commitment after resetting the cursor")
		}
	}
	stopPrefetch()
	<-done
	require.Equal(t, delivered[0].ID, delivered[1].ID)

	rm.startStatusRound(t, 1, 1000)
	dropped, err := rm.processMiniBatch(ctx, delivered)
	require.NoError(t, err)
	rm.resolveDroppedCommitments(ctx, dropped)
	require.Len(t, rm.currentRound.PendingCommitments, 1)
	root, err := rm.currentRound.Snapshot.RootHashRaw(ctx)
	require.NoError(t, err)
	block := models.NewBlock(api.NewBigIntFromUint64(1), "unicity", 0, "1.0", "test", root, nil, nil, 1000)
	storeDurableProposalForCurrentRound(t, ctx, rm, block)

	// A second round can inherit the first round's leaf through a fork. At
	// a different reference time the same request is a leaf modification.
	fork, err := rm.currentRound.Snapshot.Fork(ctx)
	require.NoError(t, err)
	cp := newChildPrecollector(nil, rm.resolveDroppedCommitments, rm.logger, 10, rm.markProofsPending, nil, "", nil)
	copy := *delivered[1]
	added, _, drops, err := cp.addBatch(ctx, fork, []*models.CertificationRequest{&copy}, 1001)
	fork.Discard(ctx)
	require.NoError(t, err)
	require.Empty(t, added)
	require.Len(t, drops, 1)
	require.Equal(t, smtbackend.RejectLeafModification, drops[0].reason)
	cp.resolveDropped(ctx, drops)

	require.NoError(t, rm.AbandonDurableProposal(ctx, block.Index, block.RootHash))
	require.ErrorContains(t, setBlockFinalizingWithCertificate(ctx, storage, block), "abandoned")
	require.ErrorContains(t, setBlockFinalizedWithCertificate(ctx, storage, block), "abandoned")
	rm.currentRound.Snapshot.Discard(ctx)
	record, err := storage.AggregatorRecordStorage().GetByStateID(ctx, commitment.StateID)
	require.NoError(t, err)
	require.Nil(t, record, "the abandoned proposal cannot answer a proof request")

	// Read through a fresh cursor as on the next round, restart or leadership takeover.
	replay, err := queue.GetUnprocessedBatch(ctx, 10)
	require.NoError(t, err)
	require.Len(t, replay, 1, "the accepted commitment must be available to certify again")
	require.Equal(t, delivered[0].ID, replay[0].ID)

	takeover := newStatusRM(t)
	takeover.storage = storage
	takeover.commitmentQueue = queue
	takeover.config = &config.Config{}
	takeover.stateTracker = state.NewSyncStateTracker()
	certified := finalizeReplay(t, takeover, 2, 1001, replay)
	require.NoError(t, rm.AbandonDurableProposal(ctx, certified.Index, certified.RootHash))
	record, err = storage.AggregatorRecordStorage().GetByStateID(ctx, commitment.StateID)
	require.NoError(t, err)
	require.NotNil(t, record)
	require.Equal(t, certified.Index, record.BlockNumber)
	require.Equal(t, commitment.CertificationData.TransactionHash, record.CertificationData.TransactionHash)
	key, err := commitment.StateID.GetTreeKey()
	require.NoError(t, err)
	proof, err := takeover.smtBackend.GetInclusionCert(ctx, key)
	require.NoError(t, err)
	value, err := commitment.LeafValue(1001)
	require.NoError(t, err)
	require.NoError(t, proof.Verify(key, value, certified.RootHash, api.SHA256))

	row, err := queue.GetByStateID(ctx, commitment.StateID)
	require.NoError(t, err)
	require.NotNil(t, row.ProcessedAt, "acknowledged only after certification")
	require.ErrorIs(t, queue.Store(ctx, commitment), interfaces.ErrDuplicateKey)
	conflict := *commitment
	conflict.CertificationData.TransactionHash = testutil.CreateTestCertificationRequest(t, "another_transaction").CertificationData.TransactionHash
	require.ErrorIs(t, queue.Store(ctx, &conflict), interfaces.ErrDuplicateKey)
}

func finalizeReplay(t *testing.T, rm *RoundManager, height int64, ref uint64, deliveries []*models.CertificationRequest) *models.Block {
	t.Helper()
	ctx := t.Context()
	rm.startStatusRound(t, height, ref)
	dropped, err := rm.processMiniBatch(ctx, deliveries)
	require.NoError(t, err)
	rm.resolveDroppedCommitments(ctx, dropped)
	require.Len(t, rm.currentRound.PendingCommitments, 1)
	root, err := rm.currentRound.Snapshot.RootHashRaw(ctx)
	require.NoError(t, err)
	block := models.NewBlock(rm.currentRound.Number, "unicity", 0, "1.0", "test", root, nil, nil, ref)
	storeDurableProposalForCurrentRound(t, ctx, rm, block)
	block.UnicityCertificate, err = testProofUC(uint64(height), uint64(height), root)
	require.NoError(t, err)
	require.NoError(t, rm.FinalizeBlock(ctx, block))
	return block
}

func TestMongoExactRetryReopensLegacyProcessedCommitment(t *testing.T) {
	ctx := t.Context()
	storage := testutil.SetupTestStorage(t, config.Config{Database: config.DatabaseConfig{ConnectTimeout: 30 * time.Second}})
	queue := storage.CommitmentQueue()
	legacy := testutil.CreateTestCertificationRequest(t, "legacy_replay")
	legacy.EffectiveTimeout = 900
	require.NoError(t, queue.Store(ctx, legacy))
	before, err := queue.GetByStateID(ctx, legacy.StateID)
	require.NoError(t, err)
	require.NoError(t, queue.MarkProcessed(ctx, []interfaces.CertificationRequestAck{{StateID: legacy.StateID}}))

	changed := *legacy
	changed.CertificationData.TransactionHash = testutil.CreateTestCertificationRequest(t, "different_legacy_request").CertificationData.TransactionHash
	require.ErrorIs(t, queue.Store(ctx, &changed), interfaces.ErrDuplicateKey)
	pending, err := queue.GetUnprocessedBatch(ctx, 10)
	require.NoError(t, err)
	require.Empty(t, pending)

	retry := *legacy
	retry.EffectiveTimeout = 1500
	retryResults := make(chan error, 2)
	for range 2 {
		go func() { retryResults <- queue.Store(ctx, &retry) }()
	}
	recovered := 0
	for range 2 {
		err := <-retryResults
		if err == nil {
			recovered++
		} else {
			require.ErrorIs(t, err, interfaces.ErrDuplicateKey)
		}
	}
	require.Equal(t, 1, recovered, "only one concurrent retry reopens the existing row")
	pending, err = queue.GetUnprocessedBatch(ctx, 10)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	require.Equal(t, before.ID, pending[0].ID)
	require.Equal(t, retry.EffectiveTimeout, pending[0].EffectiveTimeout)
	retired, err := queue.Discard(ctx, []*models.CertificationRequest{before})
	require.NoError(t, err)
	require.Empty(t, retired)

	rm := newStatusRM(t)
	rm.storage = storage
	rm.commitmentQueue = queue
	rm.config = &config.Config{}
	rm.stateTracker = state.NewSyncStateTracker()
	finalizeReplay(t, rm, 1, 1000, pending)
	require.ErrorIs(t, queue.Store(ctx, &retry), interfaces.ErrDuplicateKey)

	// If a new Redis stream entry or a replacement Mongo row for the same
	// state reaches collection, the finalized record still wins.
	require.NoError(t, queue.Delete(ctx, []api.StateID{legacy.StateID}))
	changed.EffectiveTimeout = 1500
	require.NoError(t, queue.Store(ctx, &changed))
	pending, err = queue.GetUnprocessedBatch(ctx, 10)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	rm.startStatusRound(t, 2, 1001)
	require.True(t, rm.MarkRequestAdmitted(legacy.StateID, changed.EffectiveTimeout))
	drops, err := rm.processMiniBatch(ctx, pending)
	require.NoError(t, err)
	require.Empty(t, rm.currentRound.PendingCommitments)
	require.Len(t, drops, 1)
	rm.resolveDroppedCommitments(ctx, drops)
	row, err := queue.GetByStateID(ctx, legacy.StateID)
	require.NoError(t, err)
	require.NotNil(t, row.ProcessedAt)
	require.Equal(t, api.ProofStatusUnknown, rm.ProofStatus(legacy.StateID), "the finalized proof takes precedence")
	record, err := storage.AggregatorRecordStorage().GetByStateID(ctx, legacy.StateID)
	require.NoError(t, err)
	require.Equal(t, legacy.CertificationData.TransactionHash, record.CertificationData.TransactionHash)

	expired := testutil.CreateTestCertificationRequest(t, "terminal_expiry")
	expired.EffectiveTimeout = 1001
	require.NoError(t, queue.Store(ctx, expired))
	pending, err = queue.GetUnprocessedBatch(ctx, 10)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	drops, err = rm.processMiniBatch(ctx, pending)
	require.NoError(t, err)
	rm.resolveDroppedCommitments(ctx, drops)
	require.Equal(t, api.ProofStatusExpired, rm.ProofStatus(expired.StateID))
	discarded, err := queue.GetByStateID(ctx, expired.StateID)
	require.NoError(t, err)
	require.Nil(t, discarded, "expiry retires the delivery without a processed acknowledgement")
}

func TestMongoLateFinalizingWriterPreservesFinalizedRecord(t *testing.T) {
	ctx := t.Context()
	storage := testutil.SetupTestStorage(t, config.Config{Database: config.DatabaseConfig{ConnectTimeout: 30 * time.Second}})
	queue := storage.CommitmentQueue()
	commitment := testutil.CreateTestCertificationRequest(t, "finalizing_race")
	require.NoError(t, queue.Store(ctx, commitment))

	rm := newStatusRM(t)
	rm.storage = storage
	rm.startStatusRound(t, 1, 1000)
	_, err := rm.processMiniBatch(ctx, []*models.CertificationRequest{commitment})
	require.NoError(t, err)
	root, err := rm.currentRound.Snapshot.RootHashRaw(ctx)
	require.NoError(t, err)
	block := models.NewBlock(rm.currentRound.Number, "unicity", 0, "1.0", "test", root, nil, nil, 1000)
	storeDurableProposalForCurrentRound(t, ctx, rm, block)

	// The late writer already read the proposal when its competitor
	// finalizes and acknowledges it.
	late, err := getBlockAnyFinalization(ctx, storage, block.Index)
	require.NoError(t, err)
	require.False(t, late.Finalized)
	late.UnicityCertificate = api.NewHexBytes([]byte("late"))
	block.UnicityCertificate = api.NewHexBytes([]byte("winner"))
	block.PartitionView = api.NewHexBytes([]byte("winner-view"))
	require.NoError(t, setBlockFinalizedWithCertificate(ctx, storage, block))
	require.NoError(t, queue.MarkProcessed(ctx, []interfaces.CertificationRequestAck{{StateID: commitment.StateID}}))

	require.NoError(t, setBlockFinalizingWithCertificate(ctx, storage, late))
	stored, err := storage.BlockStorage().GetByNumber(ctx, block.Index)
	require.NoError(t, err)
	require.NotNil(t, stored)
	require.Equal(t, models.FinalityStatusFinalized, stored.Status)
	require.Equal(t, block.UnicityCertificate, stored.UnicityCertificate)
	require.Equal(t, block.PartitionView, stored.PartitionView)
	record, err := storage.AggregatorRecordStorage().GetByStateID(ctx, commitment.StateID)
	require.NoError(t, err)
	require.NotNil(t, record)

	late.ProposalID = "another-proposal"
	require.ErrorContains(t, setBlockFinalizingWithCertificate(ctx, storage, late), "does not match")
}

func TestMongoStaleDropKeepsRenewedRequestPending(t *testing.T) {
	ctx := t.Context()
	storage := testutil.SetupTestStorage(t, config.Config{Database: config.DatabaseConfig{ConnectTimeout: 30 * time.Second}})
	queue := storage.CommitmentQueue()
	request := testutil.CreateTestCertificationRequest(t, "stale_expiry")
	request.EffectiveTimeout = 1000
	require.NoError(t, queue.Store(ctx, request))
	oldDelivery, err := queue.GetByStateID(ctx, request.StateID)
	require.NoError(t, err)
	require.NotNil(t, oldDelivery)

	rm := newStatusRM(t)
	rm.commitmentQueue = queue
	rm.startStatusRound(t, 1, 1000)
	drops, err := rm.processMiniBatch(ctx, []*models.CertificationRequest{oldDelivery})
	require.NoError(t, err)
	require.Len(t, drops, 1)
	require.True(t, drops[0].expired)

	// Replay an expired delivery buffered before the legacy row was reopened.
	require.NoError(t, queue.MarkProcessed(ctx, []interfaces.CertificationRequestAck{{StateID: request.StateID}}))
	request.EffectiveTimeout = 9000
	require.NoError(t, queue.Store(ctx, request))
	require.True(t, rm.MarkRequestAdmitted(request.StateID, request.EffectiveTimeout))
	rm.resolveDroppedCommitments(ctx, drops)

	require.Equal(t, api.ProofStatusPending, rm.ProofStatus(request.StateID))
	row, err := queue.GetByStateID(ctx, request.StateID)
	require.NoError(t, err)
	require.NotNil(t, row)
	require.Equal(t, oldDelivery.ID, row.ID)
	require.Equal(t, request.EffectiveTimeout, row.EffectiveTimeout)
	require.Nil(t, row.ProcessedAt)
}
