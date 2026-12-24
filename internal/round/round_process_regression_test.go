package round

import (
	"bytes"
	"context"
	"fmt"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/unicitynetwork/aggregator-go/internal/bft"
	"github.com/unicitynetwork/aggregator-go/internal/config"
	"github.com/unicitynetwork/aggregator-go/internal/events"
	"github.com/unicitynetwork/aggregator-go/internal/ha/state"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/smt"
	smtbackend "github.com/unicitynetwork/aggregator-go/internal/smt/backend"
	"github.com/unicitynetwork/aggregator-go/internal/storage/interfaces"
	"github.com/unicitynetwork/aggregator-go/internal/testutil"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

type recordedBFTProposal struct {
	blockNumber    uint64
	rootHash       []byte
	parentRootHash []byte
}

type recordingBFTClient struct {
	mu        sync.Mutex
	proposals []recordedBFTProposal
	notify    chan struct{}
}

func newRecordingBFTClient() *recordingBFTClient {
	return &recordingBFTClient{notify: make(chan struct{}, 16)}
}

func (c *recordingBFTClient) Start(context.Context) error { return nil }
func (c *recordingBFTClient) Stop()                       {}
func (c *recordingBFTClient) WaitForInitialized(context.Context) error {
	return nil
}

func (c *recordingBFTClient) CertificationRequest(_ context.Context, block *models.Block) error {
	c.mu.Lock()
	c.proposals = append(c.proposals, recordedBFTProposal{
		blockNumber:    block.Index.Uint64(),
		rootHash:       append([]byte(nil), block.RootHash...),
		parentRootHash: append([]byte(nil), block.PreviousBlockHash...),
	})
	c.mu.Unlock()
	select {
	case c.notify <- struct{}{}:
	default:
	}
	return nil
}

func (c *recordingBFTClient) snapshot() []recordedBFTProposal {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]recordedBFTProposal(nil), c.proposals...)
}

// staleBFTClient refuses every certification request, with err or else ErrStaleCertificationRound.
type staleBFTClient struct {
	called chan struct{}
	err    error
}

func (c *staleBFTClient) Start(context.Context) error { return nil }
func (c *staleBFTClient) Stop()                       {}
func (c *staleBFTClient) WaitForInitialized(context.Context) error {
	return nil
}

func (c *staleBFTClient) CertificationRequest(context.Context, *models.Block) error {
	select {
	case c.called <- struct{}{}:
	default:
	}
	if c.err != nil {
		return c.err
	}
	return bft.ErrStaleCertificationRound
}

func TestRoundProcessingUsesScheduledRoundSnapshot(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := config.Config{
		Database: config.DatabaseConfig{
			Database: "test_round_processing_uses_scheduled_round",
		},
		Processing: config.ProcessingConfig{
			CollectPhaseDuration:       200 * time.Millisecond,
			CommitmentStreamBufferSize: 16,
			MaxCommitmentsPerRound:     1000,
		},
		Sharding: config.ShardingConfig{Mode: config.ShardingModeBFTShard},
	}
	storage := testutil.SetupTestStorage(t, cfg)
	testLogger := newTestLogger(t)
	threadSafeSMT := smt.NewThreadSafeSMT(smt.NewSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits))
	rm, err := NewRoundManager(
		ctx,
		&cfg,
		testLogger,
		storage.CommitmentQueue(),
		storage,
		nil,
		state.NewSyncStateTracker(),
		nil,
		events.NewEventBus(testLogger),
		threadSafeSMT,
		nil,
	)
	require.NoError(t, err)
	recorder := newRecordingBFTClient()
	rm.bftClient = recorder

	require.NoError(t, rm.StartNewRound(ctx, api.NewBigInt(big.NewInt(1)), 1755000000))

	roundOneCommitment := testutil.CreateTestCertificationRequest(t, "scheduled_round_one")
	rm.commitmentStream <- roundOneCommitment
	require.Eventually(t, func() bool {
		rm.roundMutex.RLock()
		defer rm.roundMutex.RUnlock()
		return rm.currentRound != nil &&
			rm.currentRound.Number.Int64() == 1 &&
			len(rm.currentRound.Commitments) == 1
	}, time.Second, 10*time.Millisecond)

	roundTwoCommitment := testutil.CreateTestCertificationRequest(t, "scheduled_round_two")
	roundTwoLeaf, err := materializeCommitmentLeaf(roundTwoCommitment, 1755000000)
	require.NoError(t, err)
	roundTwoSnapshot, err := rm.smtBackend.CreateSnapshot(ctx)
	require.NoError(t, err)
	result, err := roundTwoSnapshot.AddLeavesClassified(ctx, []smtbackend.LeafInput{roundTwoLeaf})
	require.NoError(t, err)
	require.NoError(t, result.ValidateAllAccepted(1))
	roundTwoRoot, err := roundTwoSnapshot.RootHashRaw(ctx)
	require.NoError(t, err)

	require.NoError(t, rm.StartNewRoundWithSnapshot(
		ctx,
		api.NewBigInt(big.NewInt(2)), 1755000000,
		roundTwoSnapshot,
		[]*models.CertificationRequest{roundTwoCommitment},
		[]smtbackend.LeafInput{roundTwoLeaf},
		false,
		"",
	))

	require.Eventually(t, func() bool {
		return len(recorder.snapshot()) >= 1
	}, 2*time.Second, 10*time.Millisecond)

	require.Never(t, func() bool {
		for _, proposal := range recorder.snapshot() {
			if proposal.blockNumber == 1 {
				return true
			}
		}
		return false
	}, 300*time.Millisecond, 10*time.Millisecond, "superseded round 1 must not propose")

	proposals := recorder.snapshot()
	require.Len(t, proposals, 1)
	require.EqualValues(t, 2, proposals[0].blockNumber)
	require.True(t, bytes.Equal(proposals[0].rootHash, roundTwoRoot))

	finalizedBlock, err := storage.BlockStorage().GetByNumber(ctx, api.NewBigInt(big.NewInt(2)))
	require.NoError(t, err)
	require.Nil(t, finalizedBlock)

	proposedBlock, err := getBlockAnyFinalization(ctx, storage, api.NewBigInt(big.NewInt(2)))
	require.NoError(t, err)
	require.NotNil(t, proposedBlock)
	require.Equal(t, models.FinalityStatusProposed, proposedBlock.Status)

	visibleRecord, err := storage.AggregatorRecordStorage().GetByStateID(ctx, roundTwoCommitment.StateID)
	require.NoError(t, err)
	require.Nil(t, visibleRecord)

	proposedRecord, err := getAggregatorRecordAnyFinalization(ctx, storage, roundTwoCommitment.StateID)
	require.NoError(t, err)
	require.NotNil(t, proposedRecord)
	require.Equal(t, proposedBlock.ProposalID, proposedRecord.ProposalID)

	visibleRecords, err := storage.AggregatorRecordStorage().GetByBlockNumber(ctx, api.NewBigInt(big.NewInt(2)))
	require.NoError(t, err)
	require.Empty(t, visibleRecords)
}

func TestStartNewRoundAbandonsSupersededPendingRound(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	cfg := config.Config{
		Database: config.DatabaseConfig{
			Database: "test_start_new_round_abandons_superseded_pending_round",
		},
		Processing: config.ProcessingConfig{
			CollectPhaseDuration:       time.Hour,
			CommitmentStreamBufferSize: 16,
			MaxCommitmentsPerRound:     1000,
		},
		Sharding: config.ShardingConfig{Mode: config.ShardingModeBFTShard},
	}
	storage := testutil.SetupTestStorage(t, cfg)
	testLogger := newTestLogger(t)
	threadSafeSMT := smt.NewThreadSafeSMT(smt.NewSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits))
	rm, err := NewRoundManager(
		ctx,
		&cfg,
		testLogger,
		storage.CommitmentQueue(),
		storage,
		nil,
		state.NewSyncStateTracker(),
		nil,
		events.NewEventBus(testLogger),
		threadSafeSMT,
		nil,
	)
	require.NoError(t, err)
	rm.bftClient = newRecordingBFTClient()
	defer func() {
		cancel()
		rm.roundWG.Wait()
	}()

	oldCtx, oldCancel := context.WithCancel(ctx)
	commitment := testutil.CreateTestCertificationRequest(t, "abandoned_pending_round")
	discardSpy := &discardCountingSnapshot{Snapshot: testRMSnapshot(t, ctx, rm)}
	rm.currentRound = &Round{
		Number:             api.NewBigInt(big.NewInt(1)),
		StartTime:          time.Now(),
		State:              RoundStateFinalizing,
		Commitments:        []*models.CertificationRequest{commitment},
		Cancel:             oldCancel,
		Snapshot:           discardSpy,
		PendingCommitments: []*models.CertificationRequest{commitment},
		ProposalTime:       time.Now(),
	}
	rm.markProofsPending([]*models.CertificationRequest{commitment})

	require.NoError(t, rm.StartNewRound(ctx, api.NewBigInt(big.NewInt(2)), 1755000000))

	require.Equal(t, 1, discardSpy.discards)
	select {
	case <-oldCtx.Done():
	default:
		t.Fatal("superseded round context was not cancelled")
	}

	_, pending := rm.proofPending[commitment.StateID.String()]
	require.False(t, pending)
}

type resetRecordingCommitmentQueue struct {
	resetCount int
}

func (q *resetRecordingCommitmentQueue) Store(context.Context, *models.CertificationRequest) error {
	return nil
}

func (q *resetRecordingCommitmentQueue) GetByStateID(context.Context, api.StateID) (*models.CertificationRequest, error) {
	return nil, nil
}

func (q *resetRecordingCommitmentQueue) GetUnprocessedBatch(context.Context, int) ([]*models.CertificationRequest, error) {
	return nil, nil
}

func (q *resetRecordingCommitmentQueue) GetUnprocessedBatchWithCursor(context.Context, string, int) ([]*models.CertificationRequest, string, error) {
	return nil, "", nil
}

func (q *resetRecordingCommitmentQueue) StreamCertificationRequests(context.Context, chan<- *models.CertificationRequest) error {
	return nil
}

func (q *resetRecordingCommitmentQueue) MarkProcessed(context.Context, []interfaces.CertificationRequestAck) error {
	return nil
}

func (q *resetRecordingCommitmentQueue) Discard(context.Context, []*models.CertificationRequest) ([]*models.CertificationRequest, error) {
	return nil, nil
}

func (q *resetRecordingCommitmentQueue) Delete(context.Context, []api.StateID) error {
	return nil
}

func (q *resetRecordingCommitmentQueue) Count(context.Context) (int64, error) {
	return 0, nil
}

func (q *resetRecordingCommitmentQueue) CountUnprocessed(context.Context) (int64, error) {
	return 0, nil
}

func (q *resetRecordingCommitmentQueue) GetAllPending(context.Context) ([]*models.CertificationRequest, error) {
	return nil, nil
}

func (q *resetRecordingCommitmentQueue) GetByStateIDs(context.Context, []api.StateID) (map[string]*models.CertificationRequest, error) {
	return nil, nil
}

func (q *resetRecordingCommitmentQueue) Initialize(context.Context) error {
	return nil
}

func (q *resetRecordingCommitmentQueue) Close(context.Context) error {
	return nil
}

func (q *resetRecordingCommitmentQueue) ResetPendingSweep() {
	q.resetCount++
}

func TestStartNewRoundWithSnapshotAbandonAfterSnapshotCleanupResetsRedisPendingSweep(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	cfg := config.Config{
		Database: config.DatabaseConfig{
			Database: "test_start_round_snapshot_abandon_resets_pending_sweep",
		},
		Processing: config.ProcessingConfig{
			CollectPhaseDuration:       time.Hour,
			CommitmentStreamBufferSize: 16,
			MaxCommitmentsPerRound:     1000,
		},
		Storage:  config.StorageConfig{UseRedisForCommitments: true},
		Sharding: config.ShardingConfig{Mode: config.ShardingModeBFTShard},
	}
	storage := testutil.SetupTestStorage(t, cfg)
	testLogger := newTestLogger(t)
	threadSafeSMT := smt.NewThreadSafeSMT(smt.NewSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits))
	rm, err := NewRoundManager(
		ctx,
		&cfg,
		testLogger,
		storage.CommitmentQueue(),
		storage,
		nil,
		state.NewSyncStateTracker(),
		nil,
		events.NewEventBus(testLogger),
		threadSafeSMT,
		nil,
	)
	require.NoError(t, err)
	resetQueue := &resetRecordingCommitmentQueue{}
	rm.commitmentQueue = resetQueue
	rm.bftClient = newRecordingBFTClient()
	defer func() {
		cancel()
		rm.roundWG.Wait()
	}()

	oldCommitment := testutil.CreateTestCertificationRequest(t, "abandoned_precollected_round")
	oldCtx, oldCancel := context.WithCancel(ctx)
	rm.currentRound = &Round{
		Number:      api.NewBigInt(big.NewInt(1)),
		StartTime:   time.Now(),
		State:       RoundStateProcessing,
		Commitments: []*models.CertificationRequest{oldCommitment},
		Cancel:      oldCancel,
		// processRound clears Snapshot when cancellation wins before proposal.
		Snapshot:           nil,
		PendingCommitments: []*models.CertificationRequest{oldCommitment},
	}
	rm.markProofsPending([]*models.CertificationRequest{oldCommitment})

	newCommitment := testutil.CreateTestCertificationRequest(t, "new_precollected_round")
	newLeaf, err := materializeCommitmentLeaf(newCommitment, 1755000000)
	require.NoError(t, err)
	newSnapshot, err := rm.smtBackend.CreateSnapshot(ctx)
	require.NoError(t, err)
	result, err := newSnapshot.AddLeavesClassified(ctx, []smtbackend.LeafInput{newLeaf})
	require.NoError(t, err)
	require.NoError(t, result.ValidateAllAccepted(1))
	rm.markProofsPending([]*models.CertificationRequest{newCommitment})

	require.NoError(t, rm.StartNewRoundWithSnapshot(
		ctx,
		api.NewBigInt(big.NewInt(2)), 1755000000,
		newSnapshot,
		[]*models.CertificationRequest{newCommitment},
		[]smtbackend.LeafInput{newLeaf},
		false,
		"",
	))

	require.Equal(t, 1, resetQueue.resetCount)
	select {
	case <-oldCtx.Done():
	default:
		t.Fatal("superseded round context was not cancelled")
	}
	_, pending := rm.proofPending[oldCommitment.StateID.String()]
	require.False(t, pending)
	_, pending = rm.proofPending[newCommitment.StateID.String()]
	require.True(t, pending)
}

func TestStartNewRoundWithSnapshotDoesNotReplayFinalizedRoundHistory(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	cfg := config.Config{
		Database: config.DatabaseConfig{
			Database: "test_start_round_snapshot_no_replay_finalized_history",
		},
		Processing: config.ProcessingConfig{
			CollectPhaseDuration:       time.Hour,
			CommitmentStreamBufferSize: 16,
			MaxCommitmentsPerRound:     1000,
		},
		Storage:  config.StorageConfig{UseRedisForCommitments: true},
		Sharding: config.ShardingConfig{Mode: config.ShardingModeBFTShard},
	}
	storage := testutil.SetupTestStorage(t, cfg)
	testLogger := newTestLogger(t)
	threadSafeSMT := smt.NewThreadSafeSMT(smt.NewSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits))
	rm, err := NewRoundManager(
		ctx,
		&cfg,
		testLogger,
		storage.CommitmentQueue(),
		storage,
		nil,
		state.NewSyncStateTracker(),
		nil,
		events.NewEventBus(testLogger),
		threadSafeSMT,
		nil,
	)
	require.NoError(t, err)
	resetQueue := &resetRecordingCommitmentQueue{}
	rm.commitmentQueue = resetQueue
	rm.bftClient = newRecordingBFTClient()
	defer func() {
		cancel()
		rm.roundWG.Wait()
	}()

	oldCommitment := testutil.CreateTestCertificationRequest(t, "finalized_round_history")
	rm.currentRound = &Round{
		Number:      api.NewBigInt(big.NewInt(1)),
		StartTime:   time.Now(),
		State:       RoundStateFinalizing,
		Commitments: []*models.CertificationRequest{oldCommitment},
		Block:       &models.Block{},
		Snapshot:    nil,
		// A normally finalized round has historical Commitments left for
		// diagnostics, but Block is set and unresolved state is cleared.
		PendingCommitments: nil,
	}

	newCommitment := testutil.CreateTestCertificationRequest(t, "precollected_round_pending_marker")
	newLeaf, err := materializeCommitmentLeaf(newCommitment, 1755000000)
	require.NoError(t, err)
	newSnapshot, err := rm.smtBackend.CreateSnapshot(ctx)
	require.NoError(t, err)
	result, err := newSnapshot.AddLeavesClassified(ctx, []smtbackend.LeafInput{newLeaf})
	require.NoError(t, err)
	require.NoError(t, result.ValidateAllAccepted(1))
	rm.markProofsPending([]*models.CertificationRequest{newCommitment})

	require.NoError(t, rm.StartNewRoundWithSnapshot(
		ctx,
		api.NewBigInt(big.NewInt(2)), 1755000000,
		newSnapshot,
		[]*models.CertificationRequest{newCommitment},
		[]smtbackend.LeafInput{newLeaf},
		false,
		"",
	))

	require.Zero(t, resetQueue.resetCount)
	_, pending := rm.proofPending[newCommitment.StateID.String()]
	require.True(t, pending)
}

// A refused request must not leave its proposal stored for a later resume: a stale round is one BFT
// has left, and a state mismatch means the proposal was built on a state other than the certified one.
func TestRefusedCertificationRequestAbandonsStoredDurableProposal(t *testing.T) {
	for _, tc := range []struct {
		name     string
		database string
		err      error
	}{
		{"stale round", "test_stale_certification_request_abandons_durable_proposal", bft.ErrStaleCertificationRound},
		{"certified state mismatch", "test_mismatch_certification_request_abandons_durable_proposal",
			fmt.Errorf("failed to send certification request: %w", fmt.Errorf("%w: local root 01, latest UC root 02", bft.ErrCertifiedStateMismatch))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testRefusedCertificationRequestAbandonsStoredDurableProposal(t, tc.database, tc.err)
		})
	}
}

func testRefusedCertificationRequestAbandonsStoredDurableProposal(t *testing.T, database string, refusal error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := config.Config{
		Database: config.DatabaseConfig{
			Database: database,
		},
		Processing: config.ProcessingConfig{
			CollectPhaseDuration:       time.Hour,
			CommitmentStreamBufferSize: 16,
			MaxCommitmentsPerRound:     1000,
		},
		Sharding: config.ShardingConfig{Mode: config.ShardingModeBFTShard},
	}
	storage := testutil.SetupTestStorage(t, cfg)
	testLogger := newTestLogger(t)
	threadSafeSMT := smt.NewThreadSafeSMT(smt.NewSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits))
	rm, err := NewRoundManager(
		ctx,
		&cfg,
		testLogger,
		storage.CommitmentQueue(),
		storage,
		nil,
		state.NewSyncStateTracker(),
		nil,
		events.NewEventBus(testLogger),
		threadSafeSMT,
		nil,
	)
	require.NoError(t, err)
	client := &staleBFTClient{called: make(chan struct{}, 1), err: refusal}
	rm.bftClient = client
	defer func() {
		cancel()
		rm.roundWG.Wait()
	}()

	roundNumber := api.NewBigIntFromUint64(1)
	var previousRoot api.HexBytes
	var parentSnapshot smtbackend.Snapshot
	if refusal == bft.ErrCertifiedStateMismatch {
		// Shared storage has certified the predecessor but this manager is
		// still on the empty tree. Its proposal's link will nevertheless be
		// read from that newer stored row.
		parentSnapshot, err = rm.smtBackend.CreateSnapshot(ctx)
		require.NoError(t, err)
		parentRequest := testutil.CreateTestCertificationRequest(t, "certified_parent")
		parentLeaf, err := materializeCommitmentLeaf(parentRequest, 1755000000)
		require.NoError(t, err)
		parentResult, err := parentSnapshot.AddLeavesClassified(ctx, []smtbackend.LeafInput{parentLeaf})
		require.NoError(t, err)
		require.NoError(t, parentResult.ValidateAllAccepted(1))
		previousRoot = parentResult.CandidateRoot
		parent := models.NewBlock(roundNumber, "unicity", 0, "1.0", "test", previousRoot, nil, nil, 1755000000)
		parent.Finalized = true
		parent.Status = models.FinalityStatusFinalized
		require.NoError(t, storage.BlockStorage().Store(ctx, parent))
		roundNumber = api.NewBigIntFromUint64(2)
	}

	commitment := testutil.CreateTestCertificationRequest(t, "stale_durable_proposal")
	leaf, err := materializeCommitmentLeaf(commitment, 1755000000)
	require.NoError(t, err)
	snapshot, err := rm.smtBackend.CreateSnapshot(ctx)
	require.NoError(t, err)
	result, err := snapshot.AddLeavesClassified(ctx, []smtbackend.LeafInput{leaf})
	require.NoError(t, err)
	require.NoError(t, result.ValidateAllAccepted(1))
	if parentSnapshot != nil {
		// The old round snapshot was created before the local backend caught
		// up. Reading the live tree during proposal construction would now
		// give the certified parent instead of the real snapshot base.
		require.NoError(t, parentSnapshot.Commit(ctx, smtbackend.CommitMetadata{
			BlockNumber: api.NewBigIntFromUint64(1), RootHash: previousRoot,
		}))
	}

	require.NoError(t, rm.StartNewRoundWithSnapshot(
		ctx,
		roundNumber, 1755000000,
		snapshot,
		[]*models.CertificationRequest{commitment},
		[]smtbackend.LeafInput{leaf},
		false,
		"",
	))

	select {
	case <-client.called:
	case <-time.After(2 * time.Second):
		t.Fatal("expected the refusing BFT client to be called")
	}
	require.Eventually(t, func() bool {
		block, err := getBlockAnyFinalization(ctx, storage, roundNumber)
		require.NoError(t, err)
		return block != nil && block.Status == models.FinalityStatusAbandoned
	}, 2*time.Second, 10*time.Millisecond)

	abandoned, err := getBlockAnyFinalization(ctx, storage, roundNumber)
	require.NoError(t, err)
	require.NotNil(t, abandoned)
	require.Equal(t, snapshot.BaseRoot(), []byte(abandoned.ProposalBaseRoot))
	if refusal == bft.ErrCertifiedStateMismatch {
		require.Equal(t, previousRoot, abandoned.PreviousBlockHash)
		require.False(t, bytes.Equal(abandoned.PreviousBlockHash, abandoned.ProposalBaseRoot))
	}
	visibleRecord, err := storage.AggregatorRecordStorage().GetByStateID(ctx, commitment.StateID)
	require.NoError(t, err)
	require.Nil(t, visibleRecord)

	_, found, err := rm.LoadDurableProposal(ctx, roundNumber)
	require.NoError(t, err)
	require.False(t, found)
}

func TestStartNewRoundRetriesEqualFinalizingRoundProposal(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	cfg := config.Config{
		Database: config.DatabaseConfig{
			Database: "test_start_new_round_retries_equal_finalizing_round",
		},
		Processing: config.ProcessingConfig{
			CollectPhaseDuration:       time.Hour,
			CommitmentStreamBufferSize: 16,
			MaxCommitmentsPerRound:     1000,
		},
		Sharding: config.ShardingConfig{Mode: config.ShardingModeBFTShard},
	}
	storage := testutil.SetupTestStorage(t, cfg)
	testLogger := newTestLogger(t)
	threadSafeSMT := smt.NewThreadSafeSMT(smt.NewSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits))
	rm, err := NewRoundManager(
		ctx,
		&cfg,
		testLogger,
		storage.CommitmentQueue(),
		storage,
		nil,
		state.NewSyncStateTracker(),
		nil,
		events.NewEventBus(testLogger),
		threadSafeSMT,
		nil,
	)
	require.NoError(t, err)
	recorder := newRecordingBFTClient()
	rm.bftClient = recorder
	defer func() {
		cancel()
		rm.roundWG.Wait()
	}()

	commitment := testutil.CreateTestCertificationRequest(t, "repeat_uc_equal_round_retry")
	leaf, err := materializeCommitmentLeaf(commitment, 1755000000)
	require.NoError(t, err)
	snapshot := testRMSnapshot(t, ctx, rm)
	result, err := snapshot.AddLeavesClassified(ctx, []smtbackend.LeafInput{leaf})
	require.NoError(t, err)
	require.NoError(t, result.ValidateAllAccepted(1))
	rootHash, err := snapshot.RootHashRaw(ctx)
	require.NoError(t, err)

	rm.currentRound = &Round{
		Number:             api.NewBigInt(big.NewInt(7)),
		ReferenceTime:      1755000000,
		StartTime:          time.Now(),
		State:              RoundStateFinalizing,
		Commitments:        []*models.CertificationRequest{commitment},
		Snapshot:           snapshot,
		proposalBaseRoot:   snapshot.BaseRoot(),
		PendingRootHash:    append(api.HexBytes(nil), rootHash...),
		PendingLeaves:      []smtbackend.LeafInput{leaf},
		PendingCommitments: []*models.CertificationRequest{commitment},
		ProposalTime:       time.Now(),
		ProposalID:         "retry-proposal",
	}

	require.NoError(t, rm.StartNewRound(ctx, api.NewBigInt(big.NewInt(7)), 1755000000))

	require.Eventually(t, func() bool {
		return len(recorder.snapshot()) == 1
	}, time.Second, 10*time.Millisecond)

	proposals := recorder.snapshot()
	require.Len(t, proposals, 1)
	require.EqualValues(t, 7, proposals[0].blockNumber)
	require.True(t, bytes.Equal(rootHash, proposals[0].rootHash))
	require.Same(t, snapshot, rm.currentRound.Snapshot)

	// A send failure can discard the snapshot while retaining the exact
	// durable candidate. The same-round retry must still carry its base root.
	rm.roundWG.Wait()
	rm.roundMutex.Lock()
	rm.currentRound.Snapshot = nil
	rm.roundMutex.Unlock()
	snapshot.Discard(ctx)
	require.NoError(t, rm.StartNewRound(ctx, api.NewBigInt(big.NewInt(7)), 1755000000))
	require.Eventually(t, func() bool {
		return len(recorder.snapshot()) == 2
	}, time.Second, 10*time.Millisecond)
	loaded, found, err := rm.LoadDurableProposal(ctx, api.NewBigIntFromUint64(7))
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, snapshot.BaseRoot(), []byte(loaded.ProposalBaseRoot))
}

func TestProposeBlockLinksToLatestFinalizedBlockAcrossRoundGap(t *testing.T) {
	ctx := context.Background()

	cfg := config.Config{
		Database: config.DatabaseConfig{
			Database: "test_propose_block_links_to_latest_finalized_gap",
		},
		Sharding: config.ShardingConfig{Mode: config.ShardingModeBFTShard},
	}
	storage := testutil.SetupTestStorage(t, cfg)
	testLogger := newTestLogger(t)
	threadSafeSMT := smt.NewThreadSafeSMT(smt.NewSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits))
	rm, err := NewRoundManager(
		ctx,
		&cfg,
		testLogger,
		storage.CommitmentQueue(),
		storage,
		nil,
		state.NewSyncStateTracker(),
		nil,
		events.NewEventBus(testLogger),
		threadSafeSMT,
		nil,
	)
	require.NoError(t, err)
	recorder := newRecordingBFTClient()
	rm.bftClient = recorder

	parentRoot := api.HexBytes(bytes.Repeat([]byte{0x11}, 32))
	block1 := models.NewBlock(
		api.NewBigInt(big.NewInt(1)),
		cfg.Chain.ID,
		0,
		cfg.Chain.Version,
		cfg.Chain.ForkID,
		parentRoot,
		nil,
		nil,
		1755000000,
	)
	block1.Finalized = true
	require.NoError(t, storage.BlockStorage().Store(ctx, block1))

	rootHash := api.HexBytes(bytes.Repeat([]byte{0x33}, 32))
	round := &Round{
		Number:           api.NewBigInt(big.NewInt(3)),
		StartTime:        time.Now(),
		State:            RoundStateProcessing,
		ProposalID:       "gap-proposal-3",
		proposalBaseRoot: threadSafeSMT.GetRootHashRaw(),
	}
	rm.currentRound = round
	require.NoError(t, rm.proposeBlock(ctx, round, api.NewBigInt(big.NewInt(3)), rootHash))

	proposals := recorder.snapshot()
	require.Len(t, proposals, 1)
	require.EqualValues(t, 3, proposals[0].blockNumber)
	require.True(t, bytes.Equal(rootHash, proposals[0].rootHash))
	require.True(t, bytes.Equal(parentRoot, proposals[0].parentRootHash))
}
