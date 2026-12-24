package round

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"math/big"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/unicitynetwork/bft-go-base/types"

	"github.com/unicitynetwork/aggregator-go/internal/bft"
	"github.com/unicitynetwork/aggregator-go/internal/config"
	"github.com/unicitynetwork/aggregator-go/internal/events"
	"github.com/unicitynetwork/aggregator-go/internal/ha/state"
	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/metrics"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/proofpub"
	"github.com/unicitynetwork/aggregator-go/internal/proofstatus"
	"github.com/unicitynetwork/aggregator-go/internal/proofview"
	"github.com/unicitynetwork/aggregator-go/internal/smt"
	smtbackend "github.com/unicitynetwork/aggregator-go/internal/smt/backend"
	"github.com/unicitynetwork/aggregator-go/internal/storage/interfaces"
	"github.com/unicitynetwork/aggregator-go/internal/storage/redis"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// RoundState represents the current state of a round
type RoundState int

const (
	RoundStateCollecting RoundState = iota // Collecting commitments
	RoundStateProcessing                   // Processing batch and computing SMT
	RoundStateFinalizing                   // Finalizing block
)

const defaultMiniBatchSize = 500 // Number of commitments to process per SMT mini-batch

type pendingSweepResetter interface {
	ResetPendingSweep()
}

func (rs RoundState) String() string {
	switch rs {
	case RoundStateCollecting:
		return "collecting"
	case RoundStateProcessing:
		return "processing"
	case RoundStateFinalizing:
		return "finalizing"
	default:
		return "unknown"
	}
}

// Round represents a single aggregation round
type Round struct {
	Number *api.BigInt
	// ReferenceTime is pinned when the round starts and is the only time value
	// the round uses: every leaf value is built from it and it is reported as
	// the input record timestamp. Reading the latest certificate again at
	// proposal time could disagree with the leaves already inserted.
	ReferenceTime uint64
	StartTime     time.Time
	State         RoundState
	Commitments   []*models.CertificationRequest
	Cancel        context.CancelFunc
	Block         *models.Block
	// Track commitments that have been added to SMT but not yet finalized in a block.
	// Raw 32-byte SMT root (no algorithm-id prefix), matching the V2 wire format.
	PendingRootHash api.HexBytes
	// SMT snapshot for this round - allows accumulating changes before committing
	Snapshot smtbackend.Snapshot
	// Store data for persistence during FinalizeBlock
	// PendingLeaves contains only leaves that were successfully added to the SMT
	PendingLeaves []smtbackend.LeafInput
	// PendingCommitments contains only commitments whose leaves were successfully added
	// This is used for creating aggregator records (must match PendingLeaves)
	PendingCommitments []*models.CertificationRequest
	// PreCollected is true when this round starts from a precollector snapshot.
	// These rounds skip the fixed collect window.
	PreCollected bool
	// ProposalRecordsStaged is true when the precollector already wrote the
	// round's proposed aggregator records before the certification request.
	ProposalRecordsStaged bool
	ProposalID            string
	// Retain the immutable snapshot base even if a failed submission releases the snapshot.
	proposalBaseRoot api.HexBytes
	// Timing metrics for this round
	ProcessingTime     time.Duration
	ProposalTime       time.Time     // When block was proposed to BFT
	FinalizationTime   time.Time     // When block was actually finalized
	SubmissionDuration time.Duration // Child mode: time to submit root to parent
	ProofWaitDuration  time.Duration // Child mode: time spent waiting for parent proof
}

// RoundManager handles the creation of blocks and processing of commitments.
//
// The lifecycle of the RoundManager is managed by two pairs of methods:
//   - Start() and Stop(): These methods manage the overall lifecycle of the RoundManager instance.
//     Start() is called once during application initialization to set up core components
//     and restore state. Stop() is called once during application shutdown for graceful cleanup.
//   - Activate() and Deactivate(): these methods manage the RoundManager's active participation
//     in block creation based on High Availability (HA) leadership status. Activate() is called
//     when the node becomes the leader, enabling active block processing. Deactivate() is called
//     when the node loses leadership, putting it into a passive state.
//     A RoundManager can be Activated and Deactivated multiple times throughout its
//     overall Start-Stop lifecycle as leadership changes.
type RoundManager struct {
	config          *config.Config
	logger          *logger.Logger
	commitmentQueue interfaces.CommitmentQueue
	storage         interfaces.Storage
	smt             *smt.ThreadSafeSMT
	smtBackend      smtbackend.Backend
	rootClient      RootAggregatorClient
	bftClient       bft.BFTClient
	// proofPub publishes finalized states to the retained-view catalog; nil when
	// consolidation proof views are not supported by this deployment.
	proofPub     *proofpub.Publisher
	stateTracker *state.Tracker
	eventBus     *events.EventBus

	// Round management
	currentRound *Round
	roundMutex   sync.RWMutex
	// Guards the window where SMT root advances before block finalization is persisted.
	finalizationMu sync.RWMutex
	wg             sync.WaitGroup
	roundWG        sync.WaitGroup
	activeCtx      context.Context
	activeCancel   context.CancelFunc

	proofCacheMu          sync.RWMutex
	proofPending          map[string]struct{}
	pendingStreamIDs      map[string]map[string]struct{}
	latestProofReadyBlock *models.Block

	// testHookBeforeProofViewPublish runs between disk finalization in storage and the proof-view
	// publication (tests only: nil in production, installed per instance, atomically as the
	// round goroutine may be running).
	testHookBeforeProofViewPublish atomic.Pointer[func()]
	proofMetadataCache             *proofMetadataCache
	// statusTracker backs the unauthenticated proof status hints (pending/expired/unknown).
	statusTracker *proofstatus.Tracker

	// waitNotify wakes long-poll waiters (see SetWaitNotifier); nil when long-poll is not wired.
	waitNotify atomic.Pointer[func()]

	// Streaming support
	commitmentStream chan *models.CertificationRequest
	streamMutex      sync.RWMutex
	lastFetchedID    string             // Cursor for MongoDB pagination
	prefetchCancel   context.CancelFunc // Cancel function for running streamer/prefetcher
	prefetchDone     chan struct{}

	// Adaptive throughput tracking
	avgProcessingRate float64 // commitments per millisecond
	lastRoundMetrics  RoundMetrics

	// Adaptive timing
	avgFinalizationTime time.Duration // Running average of finalization time
	avgSMTUpdateTime    time.Duration // Running average of SMT update time per batch

	// Child-mode precollector: continuously collects commitments for next round.
	// Both fields are protected by roundMutex.
	precollector         *childPrecollector
	precollectorDisabled bool
	precollectorDone     chan struct{}

	// Child mode tracks the newest parent UC already accepted for finalization.
	// This prevents empty rounds from immediately reusing an older parent proof.
	lastAcceptedParentUCRound atomic.Uint64
	// referenceTime is the round reference time most recently learned from the
	// certificate chain this aggregator is anchored to: the BFT seal timestamp
	// in standalone and bft-shard modes, the parent input record timestamp in
	// child mode. A round pins it at start and never re-reads it.
	referenceTime atomic.Uint64

	// Metrics
	totalRounds      int64
	totalCommitments int64
}

type RootAggregatorClient interface {
	SubmitShardRoot(ctx context.Context, req *api.SubmitShardRootRequest) error
	GetShardProof(ctx context.Context, req *api.GetShardProofRequest) (*api.RootShardInclusionProof, error)
	CheckHealth(ctx context.Context) error
}

// RoundMetrics tracks performance metrics for a round
type RoundMetrics struct {
	CommitmentsProcessed int
	ProcessingTime       time.Duration
	RoundNumber          *api.BigInt
	Timestamp            time.Time
}

// NewRoundManager creates a new round manager
func NewRoundManager(
	ctx context.Context,
	cfg *config.Config,
	logger *logger.Logger,
	commitmentQueue interfaces.CommitmentQueue,
	storage interfaces.Storage,
	rootAggregatorClient RootAggregatorClient,
	stateTracker *state.Tracker,
	luc *types.UnicityCertificate,
	eventBus *events.EventBus,
	threadSafeSmt *smt.ThreadSafeSMT,
	trustBaseProvider interfaces.TrustBaseProvider,
) (*RoundManager, error) {
	smtBackend, err := newConfiguredSMTBackend(cfg, threadSafeSmt)
	if err != nil {
		return nil, err
	}
	rm, err := NewRoundManagerWithBackend(ctx, cfg, logger, commitmentQueue, storage, rootAggregatorClient, stateTracker, luc, eventBus, threadSafeSmt, smtBackend, trustBaseProvider)
	if err != nil {
		_ = smtBackend.Close()
		return nil, err
	}
	return rm, nil
}

func NewRoundManagerWithBackend(
	ctx context.Context,
	cfg *config.Config,
	logger *logger.Logger,
	commitmentQueue interfaces.CommitmentQueue,
	storage interfaces.Storage,
	rootAggregatorClient RootAggregatorClient,
	stateTracker *state.Tracker,
	luc *types.UnicityCertificate,
	eventBus *events.EventBus,
	threadSafeSmt *smt.ThreadSafeSMT,
	smtBackend smtbackend.Backend,
	trustBaseProvider interfaces.TrustBaseProvider,
) (*RoundManager, error) {
	if smtBackend == nil {
		smtBackend = smtbackend.NewMemoryBackend(threadSafeSmt)
	}
	rm := &RoundManager{
		config:              cfg,
		logger:              logger,
		commitmentQueue:     commitmentQueue,
		storage:             storage,
		smt:                 threadSafeSmt,
		smtBackend:          smtBackend,
		rootClient:          rootAggregatorClient,
		stateTracker:        stateTracker,
		eventBus:            eventBus,
		commitmentStream:    make(chan *models.CertificationRequest, cfg.Processing.CommitmentStreamBufferSize), // Buffer for queue streamer
		proofPending:        make(map[string]struct{}),
		statusTracker:       newStatusTracker(),
		proofMetadataCache:  newProofMetadataCache(cfg.SMT.ProofMetadataCacheEntries),
		avgProcessingRate:   1.0,                    // Initial estimate: 1 commitment per ms
		avgFinalizationTime: 200 * time.Millisecond, // Initial estimate (conservative)
		avgSMTUpdateTime:    5 * time.Millisecond,   // Initial estimate per batch
	}

	rm.statusTracker.SetReferenceTime(rm.CurrentReferenceTime)

	// Count records (SMT leaves) in Mongo; disk-backed SMT nodes live in RocksDB,
	// so the SMT collection reads ~0.
	if rm.storage != nil && rm.storage.AggregatorRecordStorage() != nil {
		metrics.SetSMTNodesPersistedCountFunc(func(countCtx context.Context) (int64, error) {
			return rm.storage.AggregatorRecordStorage().EstimatedCount(countCtx)
		})
	}
	if rm.commitmentQueue != nil {
		metrics.SetCommitmentQueueBacklogFunc(func(countCtx context.Context) (int64, error) {
			return rm.commitmentQueue.CountUnprocessed(countCtx)
		})
	}

	// create BFT client for modes that talk directly to BFT (standalone and bft-shard)
	if cfg.Sharding.Mode == config.ShardingModeStandalone || cfg.Sharding.Mode == config.ShardingModeBFTShard {
		if cfg.BFT.Enabled {
			var err error
			bftClient, err := bft.NewBFTClient(ctx, &cfg.BFT, rm, trustBaseProvider, luc, logger, eventBus)
			if err != nil {
				return nil, fmt.Errorf("failed to create BFT client: %w", err)
			}
			rm.bftClient = bftClient
			if err := rm.initProofViews(cfg, bftClient); err != nil {
				return nil, err
			}
		} else {
			nextBlockNumber := api.NewBigInt(nil)
			lastBlockNumber := api.NewBigInt(big.NewInt(0))
			if rm.storage != nil && rm.storage.BlockStorage() != nil {
				var err error
				lastBlockNumber, err = rm.storage.BlockStorage().GetLatestNumber(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to fetch latest block number: %w", err)
				}
				if lastBlockNumber == nil {
					lastBlockNumber = api.NewBigInt(big.NewInt(0))
				}
			}
			nextBlockNumber.Add(lastBlockNumber.Int, big.NewInt(1))
			rm.bftClient = bft.NewBFTClientStub(logger, rm, nextBlockNumber, cfg.BFT.StubDelay)
		}
	}
	return rm, nil
}

// Start begins the round manager operation
func (rm *RoundManager) Start(ctx context.Context) error {
	rm.logger.WithContext(ctx).Info("Starting Round Manager",
		"batchLimit", rm.config.Processing.BatchLimit)

	if rm.usesDiskSMTBackend() {
		if _, err := rm.restoreOrVerifySMT(ctx); err != nil {
			return fmt.Errorf("failed to restore SMT from storage: %w", err)
		}
		// A stale disk follower (empty local RocksDB with existing finalized
		// history) defers all catch-up to the live BlockSyncer. It must not run
		// leader-only unfinalized-block recovery, which would try to apply a
		// single block onto an empty tree and fail.
		staleFollower, err := rm.diskAwaitingFollowerCatchup(ctx)
		if err != nil {
			return fmt.Errorf("failed to determine disk follower catch-up state: %w", err)
		}
		if staleFollower {
			// Nothing verified to publish yet; BlockSyncer refreshes the proof view per replayed block.
			rm.logger.Info("Stale disk follower; skipping unfinalized-block recovery, BlockSyncer will catch up")
		} else {
			recoveryResult, err := recoverUnfinalizedBlock(ctx, rm.logger, rm.storage, rm.commitmentQueue, false)
			if err != nil {
				return fmt.Errorf("failed to recover unfinalized block: %w", err)
			}
			if recoveryResult.Recovered {
				rm.logger.Info("Recovered unfinalized block during startup",
					"blockNumber", recoveryResult.BlockNumber.String(),
					"stateCount", len(recoveryResult.StateIDs))
				if err := rm.syncDiskSMTAfterRecoveredBlock(ctx, recoveryResult); err != nil {
					return fmt.Errorf("failed to sync disk SMT after recovered block: %w", err)
				}
			}
			if err := rm.refreshDiskProofView(ctx); err != nil {
				return fmt.Errorf("failed to initialize disk SMT proof view: %w", err)
			}
		}
	} else {
		recoveryResult, err := RecoverUnfinalizedBlock(ctx, rm.logger, rm.storage, rm.commitmentQueue)
		if err != nil {
			return fmt.Errorf("failed to recover unfinalized block: %w", err)
		}
		if recoveryResult.Recovered {
			rm.logger.Info("Recovered unfinalized block during startup",
				"blockNumber", recoveryResult.BlockNumber.String(),
				"stateCount", len(recoveryResult.StateIDs))
		}

		if _, err := rm.restoreOrVerifySMT(ctx); err != nil {
			return fmt.Errorf("failed to restore SMT from storage: %w", err)
		}
	}

	rm.publishStartupView(ctx)

	rm.logger.Info("Round Manager started successfully.")
	return nil
}

// Stop gracefully stops the round manager
func (rm *RoundManager) Stop(ctx context.Context) error {
	rm.logger.Info("Stopping Round Manager")

	if err := rm.Deactivate(ctx); err != nil {
		rm.logger.WithContext(ctx).Error("Failed to deactivate Round Manager", "error", err.Error())
	}

	// Wait for goroutines to finish
	rm.wg.Wait()

	if rm.smtBackend != nil {
		if err := rm.smtBackend.Close(); err != nil {
			return fmt.Errorf("failed to close SMT backend: %w", err)
		}
	}

	rm.logger.Info("Round Manager stopped")
	return nil
}

// CheckParentHealth verifies the parent aggregator is reachable when running in child mode.
func (rm *RoundManager) CheckParentHealth(ctx context.Context) error {
	if rm.config.Sharding.Mode != config.ShardingModeChild || rm.rootClient == nil {
		return nil
	}
	return rm.rootClient.CheckHealth(ctx)
}

// GetCurrentRound returns information about the current round
func (rm *RoundManager) GetCurrentRound() *Round {
	rm.roundMutex.RLock()
	defer rm.roundMutex.RUnlock()

	if rm.currentRound == nil {
		return nil
	}

	// Return a copy to avoid race conditions
	return &Round{
		Number:      rm.currentRound.Number,
		StartTime:   rm.currentRound.StartTime,
		State:       rm.currentRound.State,
		Commitments: append([]*models.CertificationRequest(nil), rm.currentRound.Commitments...),
		Block:       rm.currentRound.Block,
	}
}

// GetStreamingMetrics returns metrics about the streaming performance
func (rm *RoundManager) GetStreamingMetrics() map[string]interface{} {
	rm.streamMutex.RLock()
	defer rm.streamMutex.RUnlock()

	channelUtilization := float64(len(rm.commitmentStream)) / float64(cap(rm.commitmentStream)) * 100

	return map[string]interface{}{
		"avgProcessingRate":       rm.avgProcessingRate,
		"targetCommitmentsPerSec": int(rm.avgProcessingRate * 1000),
		"channelSize":             len(rm.commitmentStream),
		"channelCapacity":         cap(rm.commitmentStream),
		"channelUtilization":      fmt.Sprintf("%.2f%%", channelUtilization),
		"adaptiveTiming": map[string]interface{}{
			"avgFinalizationTime": rm.avgFinalizationTime.String(),
			"avgSMTUpdateTime":    rm.avgSMTUpdateTime.String(),
		},
		"lastRound": map[string]interface{}{
			"number":               rm.lastRoundMetrics.RoundNumber,
			"commitmentsProcessed": rm.lastRoundMetrics.CommitmentsProcessed,
			"processingTime":       rm.lastRoundMetrics.ProcessingTime.String(),
			"timestamp":            rm.lastRoundMetrics.Timestamp,
		},
	}
}

// GetSMT returns the thread-safe SMT instance for inclusion proof generation
func (rm *RoundManager) GetSMT() *smt.ThreadSafeSMT {
	return rm.smt
}

func (rm *RoundManager) GetSMTBackend() smtbackend.Backend {
	return rm.smtBackend
}

func (rm *RoundManager) CommittedRoot(ctx context.Context) ([]byte, *api.BigInt, error) {
	if rm.smtBackend == nil {
		return nil, nil, fmt.Errorf("SMT backend is not initialized")
	}
	state, err := rm.smtBackend.CommittedState(ctx)
	if err != nil {
		return nil, nil, err
	}
	return state.RootHash, state.BlockNumber, nil
}

// FinalizationReadLock blocks only during the commit+finalize window to avoid root/block mismatches in proofs.
func (rm *RoundManager) FinalizationReadLock() func() {
	rm.finalizationMu.RLock()
	return func() { rm.finalizationMu.RUnlock() }
}

func (rm *RoundManager) GetKnownNotReadyBlock(stateID api.StateID) (*models.Block, bool) {
	rm.proofCacheMu.RLock()
	defer rm.proofCacheMu.RUnlock()

	if _, ok := rm.proofPending[stateID.String()]; !ok || rm.latestProofReadyBlock == nil {
		return nil, false
	}
	return rm.latestProofReadyBlock, true
}

func (rm *RoundManager) GetProofReadyBlockByRoot(rootHash api.HexBytes) (*models.Block, bool) {
	rm.proofCacheMu.RLock()
	defer rm.proofCacheMu.RUnlock()

	if rm.proofMetadataCache == nil {
		return nil, false
	}
	return rm.proofMetadataCache.getBlock(rootHash)
}

func (rm *RoundManager) GetCachedProofMetadata(stateID api.StateID, rootHash api.HexBytes) (*models.Block, *models.AggregatorRecord, bool) {
	rm.proofCacheMu.RLock()
	defer rm.proofCacheMu.RUnlock()

	if rm.proofMetadataCache == nil {
		return nil, nil, false
	}
	return rm.proofMetadataCache.get(stateID, rootHash)
}

func (rm *RoundManager) GetProofCacheStats() (pending int, records int, blocks int) {
	rm.proofCacheMu.RLock()
	defer rm.proofCacheMu.RUnlock()

	records, blocks = rm.proofMetadataCache.stats()
	return len(rm.proofPending), records, blocks
}

func (rm *RoundManager) markProofsPending(commitments []*models.CertificationRequest) {
	if len(commitments) == 0 {
		return
	}

	rm.proofCacheMu.Lock()
	defer rm.proofCacheMu.Unlock()
	for _, commitment := range commitments {
		if commitment != nil {
			rm.proofPending[commitment.StateID.String()] = struct{}{}
			// also covers requests replayed from the queue after a restart (never admitted here)
			rm.statusTracker.MarkInRound(commitment.StateID, commitmentDeadline(commitment))
		}
	}
}

func (rm *RoundManager) markProofsReady(block *models.Block, stateIDs []api.StateID, records []*models.AggregatorRecord) {
	rm.proofCacheMu.Lock()
	defer rm.proofCacheMu.Unlock()

	rm.latestProofReadyBlock = block
	if rm.proofMetadataCache != nil {
		rm.proofMetadataCache.add(block, records)
	}
	for _, stateID := range stateIDs {
		delete(rm.proofPending, stateID.String())
	}
	rm.statusTracker.ClearFinalized(stateIDs...)
}

// clearProofPending forgets which requests this node's rounds have pulled (abandoned rounds,
// discarded precollector, deactivation). Admitted requests are still in the shared queue and
// will be pulled again: they stay pending in the status hints, only handed back to the queue.
// Deactivation alone also resets the status memory (see Deactivate).
func (rm *RoundManager) clearProofPending() {
	rm.proofCacheMu.Lock()
	defer rm.proofCacheMu.Unlock()
	rm.proofPending = make(map[string]struct{})
	rm.pendingStreamIDs = nil
	rm.statusTracker.ReturnAllToQueue()
}

func (rm *RoundManager) clearProofsPending(commitments []*models.CertificationRequest) {
	if len(commitments) == 0 {
		return
	}

	rm.proofCacheMu.Lock()
	defer rm.proofCacheMu.Unlock()
	for _, commitment := range commitments {
		if commitment != nil {
			delete(rm.proofPending, commitment.StateID.String())
			delete(rm.pendingStreamIDs, commitment.StateID.String())
			rm.statusTracker.ReturnToQueue(commitment.StateID) // back in the queue, swept by deadline again
		}
	}
}

func (rm *RoundManager) clearProofStateIDsPending(stateIDs []api.StateID) {
	if len(stateIDs) == 0 {
		return
	}

	rm.proofCacheMu.Lock()
	defer rm.proofCacheMu.Unlock()
	for _, stateID := range stateIDs {
		delete(rm.proofPending, stateID.String())
	}
	rm.statusTracker.ClearFinalized(stateIDs...)
}

// GetStats returns round manager statistics
func (rm *RoundManager) GetStats() map[string]interface{} {
	rm.roundMutex.RLock()
	defer rm.roundMutex.RUnlock()

	stats := map[string]interface{}{
		"totalRounds":      atomic.LoadInt64(&rm.totalRounds),
		"totalCommitments": atomic.LoadInt64(&rm.totalCommitments),
	}

	if rm.currentRound != nil {
		stats["currentRound"] = map[string]interface{}{
			"number":          rm.currentRound.Number.String(),
			"state":           rm.currentRound.State.String(),
			"startTime":       rm.currentRound.StartTime,
			"commitmentCount": len(rm.currentRound.Commitments),
			"age":             time.Since(rm.currentRound.StartTime).String(),
		}
	}

	return stats
}

// StartNewRound starts a new round for processing commitments (delegates to unified function)
func (rm *RoundManager) StartNewRound(ctx context.Context, roundNumber *api.BigInt, referenceTime uint64) error {
	rm.abandonSupersededRound(ctx, roundNumber, referenceTime)
	return rm.StartNewRoundWithSnapshot(ctx, roundNumber, referenceTime, nil, nil, nil, false, "")
}

// abandonSupersededRound drops an unresolved round which the new round supersedes, with its
// snapshot, precollected state and pending sweep. The requests it had pulled are still in the
// shared queue: their status hints stay pending (see clearProofPending).
func (rm *RoundManager) abandonSupersededRound(ctx context.Context, roundNumber *api.BigInt, referenceTime uint64) {
	rm.roundMutex.Lock()
	supersededSnapshot, resetPendingSweep, unresolved := rm.abandonSupersededRoundLocked(roundNumber, referenceTime)
	rm.roundMutex.Unlock()
	if supersededSnapshot != nil {
		supersededSnapshot.Discard(ctx)
	}
	if unresolved {
		resetDone := rm.discardActivePrecollector(ctx)
		if resetPendingSweep && !resetDone {
			rm.clearProofPending()
			rm.resetRedisPendingSweep(ctx)
		}
	}
}

// StartNewRoundWithSnapshot starts a new round, optionally with pre-collected data.
// If snapshot/commitments are nil, an empty snapshot is created and the fixed
// collect path is used.
// ErrDeactivated is returned by StartNewRoundWithSnapshot when the round manager
// has been deactivated. The check and the decision not to start are atomic under roundMutex.
var ErrDeactivated = fmt.Errorf("round manager deactivated")

func (rm *RoundManager) StartNewRoundWithSnapshot(
	ctx context.Context,
	roundNumber *api.BigInt,
	referenceTime uint64,
	snapshot smtbackend.Snapshot,
	commitments []*models.CertificationRequest,
	leaves []smtbackend.LeafInput,
	proposalRecordsStaged bool,
	proposalID string,
) error {
	rm.logger.WithContext(ctx).Info("StartNewRound called",
		"roundNumber", roundNumber.String(),
		"commitments", len(commitments))

	rm.roundMutex.Lock()

	if rm.precollectorDisabled {
		rm.roundMutex.Unlock()
		if snapshot != nil {
			snapshot.Discard(ctx)
		}
		rm.logger.WithContext(ctx).Info("Skipping round start - deactivated",
			"roundNumber", roundNumber.String())
		return ErrDeactivated
	}

	roundCtx := ctx
	if rm.activeCtx != nil {
		roundCtx = rm.activeCtx
	}

	if rm.currentRound != nil {
		currentRoundNumber := rm.currentRound.Number
		currentRoundState := rm.currentRound.State
		currentRoundAge := time.Since(rm.currentRound.StartTime)
		currentRoundNumberString := "<nil>"
		if currentRoundNumber != nil {
			currentRoundNumberString = currentRoundNumber.String()
		}
		rm.logger.WithContext(ctx).Info("Previous round state",
			"previousRoundNumber", currentRoundNumberString,
			"previousRoundState", currentRoundState.String(),
			"previousRoundAge", currentRoundAge.String())
		if currentRoundNumber != nil && currentRoundNumber.Cmp(roundNumber.Int) == 0 &&
			rm.currentRound.ReferenceTime == referenceTime {
			retryRound := rm.currentRound
			shouldRetry := retryRound.State == RoundStateFinalizing && !retryRound.ProposalTime.IsZero()
			rm.roundMutex.Unlock()
			if snapshot != nil {
				snapshot.Discard(ctx)
			}
			if shouldRetry {
				rm.logger.WithContext(ctx).Info("Retrying existing round proposal",
					"roundNumber", roundNumber.String(),
					"currentRoundState", currentRoundState.String())
				rm.startRoundProposalRetry(roundCtx, retryRound)
			} else {
				rm.logger.WithContext(ctx).Info("Skipping duplicate round start",
					"roundNumber", roundNumber.String(),
					"currentRoundState", currentRoundState.String())
			}
			return nil
		}
		if currentRoundNumber != nil && currentRoundNumber.Cmp(roundNumber.Int) > 0 {
			rm.roundMutex.Unlock()
			if snapshot != nil {
				snapshot.Discard(ctx)
			}
			rm.logger.WithContext(ctx).Info("Skipping stale round start",
				"roundNumber", roundNumber.String(),
				"currentRoundNumber", currentRoundNumberString,
				"currentRoundState", currentRoundState.String())
			return nil
		}
	}

	preCollected := snapshot != nil
	if snapshot == nil {
		var err error
		snapshot, err = rm.smtBackend.CreateSnapshot(ctx)
		if err != nil {
			rm.roundMutex.Unlock()
			return fmt.Errorf("failed to create SMT snapshot: %w", err)
		}
	}
	if commitments == nil {
		commitments = make([]*models.CertificationRequest, 0)
	}
	if leaves == nil {
		leaves = make([]smtbackend.LeafInput, 0)
	}

	supersededSnapshot, resetPendingSweep, _ := rm.abandonSupersededRoundLocked(roundNumber, referenceTime)
	if resetPendingSweep {
		rm.signalRedisPendingSweepReset()
	}
	processCtx, processCancel := context.WithCancel(roundCtx)
	if proposalID == "" {
		proposalID = uuid.NewString()
	}

	rm.setReferenceTime(referenceTime)

	round := &Round{
		Number:                roundNumber,
		ReferenceTime:         referenceTime,
		StartTime:             time.Now(),
		State:                 RoundStateProcessing,
		Commitments:           commitments,
		Cancel:                processCancel,
		Snapshot:              snapshot,
		PendingLeaves:         leaves,
		PendingCommitments:    commitments, // In child mode, commitments are already filtered by pre-collection
		PreCollected:          preCollected,
		ProposalRecordsStaged: proposalRecordsStaged,
		ProposalID:            proposalID,
		proposalBaseRoot:      snapshot.BaseRoot(),
	}
	rm.currentRound = round

	// Start precollector on the first child-mode round so it begins collecting
	// commitments into a chained snapshot while the current round processes.
	if rm.config.Sharding.Mode.IsChild() && rm.precollector == nil && !rm.precollectorDisabled {
		rm.startPrecollectorLocked(roundCtx, snapshot, nil)
	}

	rm.roundWG.Go(func() {
		if err := rm.processRound(processCtx, round); err != nil {
			if processCtx.Err() != nil || errors.Is(err, context.Canceled) {
				rm.logger.WithContext(roundCtx).Info("Round processing stopped after cancellation",
					"roundNumber", roundNumber.String())
				return
			}
			rm.logger.WithContext(roundCtx).Error("Round processing failed, requesting shutdown",
				"roundNumber", roundNumber.String(),
				"error", err.Error())
			if rm.eventBus != nil {
				rm.eventBus.Publish(events.TopicFatalError, events.FatalErrorEvent{
					Source: "round_manager",
					Error:  err.Error(),
				})
			}
		}
	})

	rm.roundMutex.Unlock()

	if supersededSnapshot != nil {
		supersededSnapshot.Discard(ctx)
	}

	rm.logger.WithContext(ctx).Info("Started new round",
		"roundNumber", roundNumber.String(),
		"commitments", len(commitments))

	return nil
}

func (rm *RoundManager) startRoundProposalRetry(ctx context.Context, round *Round) {
	rm.roundWG.Go(func() {
		if err := rm.retryRoundProposal(ctx, round); err != nil {
			rm.roundMutex.RLock()
			superseded := rm.currentRound != round
			rm.roundMutex.RUnlock()
			if superseded || ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, bft.ErrStaleCertificationRound) {
				rm.logger.WithContext(ctx).Info("Round proposal retry stopped",
					"error", err.Error())
				return
			}
			roundNumber := "<nil>"
			if round != nil && round.Number != nil {
				roundNumber = round.Number.String()
			}
			rm.logger.WithContext(ctx).Error("Round proposal retry failed, requesting shutdown",
				"roundNumber", roundNumber,
				"error", err.Error())
			if rm.eventBus != nil {
				rm.eventBus.Publish(events.TopicFatalError, events.FatalErrorEvent{
					Source: "round_manager",
					Error:  err.Error(),
				})
			}
		}
	})
}

func (rm *RoundManager) retryRoundProposal(ctx context.Context, round *Round) error {
	if round == nil || round.Number == nil {
		return fmt.Errorf("no round to retry")
	}

	rm.roundMutex.Lock()
	if rm.currentRound != round {
		rm.roundMutex.Unlock()
		return bft.ErrStaleCertificationRound
	}
	rootHash := append(api.HexBytes(nil), round.PendingRootHash...)
	if len(rootHash) == 0 && round.Snapshot != nil {
		rootHashRaw, err := round.Snapshot.RootHashRaw(ctx)
		if err != nil {
			rm.roundMutex.Unlock()
			return fmt.Errorf("failed to get SMT snapshot root: %w", err)
		}
		rootHash = append(api.HexBytes(nil), rootHashRaw...)
		round.PendingRootHash = rootHash
	}
	if len(rootHash) == 0 {
		rm.roundMutex.Unlock()
		return fmt.Errorf("round %s has no proposal root to retry", round.Number.String())
	}
	round.ProposalTime = time.Now()
	roundNumber := round.Number
	rm.roundMutex.Unlock()

	return rm.proposeBlock(ctx, round, roundNumber, rootHash)
}

// abandonSupersededRoundLocked cancels the current round when it is being
// superseded by a newer one and returns its unproposed snapshot (or nil) for the
// caller to discard after releasing roundMutex. Proof-pending markers owned by
// unresolved superseded commitments are removed without disturbing newer markers.
// abandonSupersededRoundLocked drops the current round when a later round is
// starting, or when the same round is restarting under a different reference
// time. The second case matters because the round's leaves are built from the
// reference time: a repeat certificate carrying a new seal timestamp makes the
// leaves already inserted unusable, so the round has to be re-collected rather
// than proposed under a timestamp its leaves do not match.
func (rm *RoundManager) abandonSupersededRoundLocked(roundNumber *api.BigInt, referenceTime uint64) (smtbackend.Snapshot, bool, bool) {
	if rm.currentRound == nil {
		return nil, false, false
	}
	if roundNumber == nil ||
		roundNumber.Int == nil ||
		rm.currentRound.Number == nil {
		return nil, false, false
	}
	order := rm.currentRound.Number.Cmp(roundNumber.Int)
	if order > 0 {
		return nil, false, false
	}
	if order == 0 && rm.currentRound.ReferenceTime == referenceTime {
		return nil, false, false
	}
	unresolved := rm.currentRound.Block == nil
	resetPendingSweep := unresolved &&
		(len(rm.currentRound.PendingCommitments) > 0 || len(rm.currentRound.Commitments) > 0)
	if resetPendingSweep {
		rm.clearProofsPending(rm.currentRound.Commitments)
		rm.clearProofsPending(rm.currentRound.PendingCommitments)
	}
	if rm.currentRound.Cancel != nil {
		rm.currentRound.Cancel()
		rm.currentRound.Cancel = nil
	}

	superseded := rm.currentRound.Snapshot
	rm.currentRound.Snapshot = nil
	rm.currentRound.PendingRootHash = nil
	rm.currentRound.PendingLeaves = nil
	rm.currentRound.PendingCommitments = nil
	rm.currentRound = nil
	return superseded, resetPendingSweep, unresolved
}

func (rm *RoundManager) processRound(ctx context.Context, round *Round) error {
	if round == nil || round.Number == nil {
		return fmt.Errorf("no round to process")
	}
	roundNumber := round.Number
	preCollected := round.PreCollected
	proposed := false
	defer func() {
		if proposed {
			return
		}
		// Claim the snapshot under the lock so this and abandonSupersededRoundLocked
		// cannot both discard it; whichever nils it first owns the discard.
		rm.roundMutex.Lock()
		snapshot := round.Snapshot
		round.Snapshot = nil
		rm.roundMutex.Unlock()
		if snapshot != nil {
			snapshot.Discard(context.Background())
		}
	}()

	rm.roundMutex.Lock()
	if rm.currentRound != round {
		rm.roundMutex.Unlock()
		return nil
	}
	rm.roundMutex.Unlock()

	if !preCollected && !rm.config.Sharding.Mode.IsChild() {
		collectDuration := rm.config.Processing.CollectPhaseDuration
		if collectDuration <= 0 {
			collectDuration = 200 * time.Millisecond
		}
		miniBatchSize := rm.collectMiniBatchSize()
		deadline := time.Now().Add(collectDuration)
		flushCalls := 0
		flushAdded := 0
		var flushTotal time.Duration
		var flushMax time.Duration
		var finalFlush time.Duration
		finalFlushAdded := 0
		collectedCount := 0

		for time.Now().Before(deadline) {
			rm.roundMutex.Lock()
			if rm.currentRound != round {
				rm.roundMutex.Unlock()
				return nil
			}
			select {
			case commitment := <-rm.commitmentStream:
				round.Commitments = append(round.Commitments, commitment)
				var dropped []commitmentDrop
				if len(round.Commitments)%miniBatchSize == 0 {
					batch := round.Commitments[len(round.Commitments)-miniBatchSize:]
					var err error
					pendingBefore := len(round.PendingCommitments)
					flushStart := time.Now()
					dropped, err = rm.processMiniBatchForRound(ctx, round, batch)
					flushElapsed := time.Since(flushStart)
					added := len(round.PendingCommitments) - pendingBefore
					flushCalls++
					flushAdded += added
					flushTotal += flushElapsed
					if flushElapsed > flushMax {
						flushMax = flushElapsed
					}
					if err != nil {
						rm.roundMutex.Unlock()
						return err
					}
				}
				rm.roundMutex.Unlock()
				rm.resolveDroppedCommitments(ctx, dropped)
			case <-ctx.Done():
				rm.roundMutex.Unlock()
				return ctx.Err()
			default:
				rm.roundMutex.Unlock()
				time.Sleep(10 * time.Millisecond)
			}
		}

		rm.roundMutex.Lock()
		if rm.currentRound != round {
			rm.roundMutex.Unlock()
			return nil
		}
		remaining := len(round.Commitments) % miniBatchSize
		var dropped []commitmentDrop
		if remaining > 0 {
			batch := round.Commitments[len(round.Commitments)-remaining:]
			var err error
			pendingBefore := len(round.PendingCommitments)
			flushStart := time.Now()
			dropped, err = rm.processMiniBatchForRound(ctx, round, batch)
			finalFlush = time.Since(flushStart)
			finalFlushAdded = len(round.PendingCommitments) - pendingBefore
			flushCalls++
			flushAdded += finalFlushAdded
			flushTotal += finalFlush
			if finalFlush > flushMax {
				flushMax = finalFlush
			}
			if err != nil {
				rm.roundMutex.Unlock()
				return err
			}
		}
		collectedCount = len(round.Commitments)
		rm.roundMutex.Unlock()
		rm.resolveDroppedCommitments(ctx, dropped)
		if flushCalls > 0 {
			rm.logger.WithContext(ctx).Debug("Round collection flush",
				"roundNumber", roundNumber.String(),
				"commitments", collectedCount,
				"miniBatchSize", miniBatchSize,
				"flushCalls", flushCalls,
				"flushAdded", flushAdded,
				"flushTotal", flushTotal.String(),
				"flushMax", flushMax.String(),
				"finalFlush", finalFlush.String(),
				"finalFlushAdded", finalFlushAdded,
				"collectDuration", collectDuration.String())
		}
	}

	rm.startActivePrecollectorIfNeeded(ctx, round)

	rm.roundMutex.Lock()
	if rm.currentRound != round {
		rm.roundMutex.Unlock()
		return nil
	}
	commitmentCount := len(round.Commitments)
	var rootHash api.HexBytes
	if round.Snapshot != nil {
		rootHashRaw, err := round.Snapshot.RootHashRaw(ctx)
		if err != nil {
			rm.roundMutex.Unlock()
			return fmt.Errorf("failed to get SMT snapshot root: %w", err)
		}
		rootHash = rootHashRaw
	}
	round.PendingRootHash = rootHash
	round.ProposalTime = time.Now()
	rm.roundMutex.Unlock()

	rm.logger.WithContext(ctx).Info("processRound called",
		"roundNumber", roundNumber.String(),
		"commitments", commitmentCount,
		"rootHash", rootHash.String())

	if err := rm.proposeBlock(ctx, round, roundNumber, rootHash); err != nil {
		if errors.Is(err, bft.ErrStaleCertificationRound) {
			rm.logger.WithContext(ctx).Info("Dropping stale round proposal",
				"roundNumber", roundNumber.String(),
				"error", err.Error())
			return nil
		}
		return fmt.Errorf("failed to propose block: %w", err)
	}
	proposed = true

	atomic.AddInt64(&rm.totalRounds, 1)
	atomic.AddInt64(&rm.totalCommitments, int64(commitmentCount))

	rm.logger.WithContext(ctx).Info("Round completed",
		"roundNumber", roundNumber.String(),
		"commitments", commitmentCount)

	return nil
}

// redisCommitmentStreamer uses StreamCertificationRequests to continuously stream commitments.
// If connection fails, it retries every 5 seconds until context is cancelled.
func (rm *RoundManager) redisCommitmentStreamer(ctx context.Context) {
	rm.logger.WithContext(ctx).Info("Redis commitment streamer started")

	const retryInterval = 5 * time.Second

	for {
		err := rm.commitmentQueue.StreamCertificationRequests(ctx, rm.commitmentStream)

		if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			rm.logger.WithContext(ctx).Info("Redis commitment streamer stopped gracefully")
			return
		}

		rm.logger.WithContext(ctx).Error("Redis commitment streamer error, will retry",
			"error", err.Error(), "retryIn", retryInterval)

		select {
		case <-ctx.Done():
			return
		case <-time.After(retryInterval):
		}

		rm.logger.WithContext(ctx).Info("Attempting to reconnect Redis commitment streamer")
	}
}

// commitmentPrefetcher continuously fetches commitments from storage and feeds them into the stream
func (rm *RoundManager) commitmentPrefetcher(ctx context.Context) {
	rm.logger.WithContext(ctx).Info("Commitment prefetcher started")

	ticker := time.NewTicker(10 * time.Millisecond) // Check more frequently for high throughput
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			rm.logger.WithContext(ctx).Info("Commitment prefetcher context cancelled")
			return
		case <-ticker.C:
			// Check channel space - be conservative to avoid race conditions
			channelSpace := cap(rm.commitmentStream) - len(rm.commitmentStream)

			if channelSpace > 100 { // Only fetch if we have reasonable space
				// Get current cursor
				rm.streamMutex.RLock()
				cursor := rm.lastFetchedID
				rm.streamMutex.RUnlock()

				// Fetch only what we can fit, with some buffer for concurrent consumption
				// Fetch smaller batches to avoid overwhelming the channel
				fetchSize := min(channelSpace-50, 500) // Smaller batches, leave buffer
				if fetchSize <= 0 {
					continue
				}

				// Fetch batch using cursor
				commitments, _, err := rm.commitmentQueue.GetUnprocessedBatchWithCursor(ctx, cursor, fetchSize)
				if err != nil {
					rm.logger.WithContext(ctx).Error("Failed to fetch commitments", "error", err.Error())
					continue
				}

				// If we got no commitments and have a cursor, reset it to check for new ones
				if len(commitments) == 0 && cursor != "" {
					// Check if there are actually unprocessed commitments
					unprocessedCount, _ := rm.commitmentQueue.CountUnprocessed(ctx)
					if unprocessedCount > 0 {
						rm.logger.WithContext(ctx).Info("Resetting cursor to fetch new commitments",
							"unprocessedCount", unprocessedCount,
							"oldCursor", cursor)
						rm.streamMutex.Lock()
						rm.lastFetchedID = ""
						rm.streamMutex.Unlock()
						continue // Try again with reset cursor
					}
				}

				// Push to channel
				addedCount := 0
				lastAddedIdx := -1
				for i, commitment := range commitments {
					select {
					case rm.commitmentStream <- commitment:
						addedCount++
						lastAddedIdx = i
					case <-ctx.Done():
						return
					default:
						// Channel full, stop trying to add more
						goto DonePushing
					}
				}
			DonePushing:

				// Update cursor based on what we actually added
				if lastAddedIdx >= 0 {
					// Update cursor to the last successfully added commitment
					rm.streamMutex.Lock()
					rm.lastFetchedID = commitments[lastAddedIdx].ID.Hex()
					rm.streamMutex.Unlock()
				}
				// If we couldn't add ANY commitments (lastAddedIdx = -1),
				// we keep the cursor unchanged so we'll retry these same commitments

				if len(commitments) > 0 {
					rm.logger.WithContext(ctx).Debug("Prefetched commitments",
						"fetched", len(commitments),
						"added", addedCount,
						"skipped", len(commitments)-addedCount,
						"channelSize", len(rm.commitmentStream))
				}
			}
		}
	}
}

// restoreSmtFromStorage restores the SMT tree from persisted nodes in storage
func (rm *RoundManager) restoreSmtFromStorage(ctx context.Context) (*api.BigInt, error) {
	rm.logger.Info("Starting SMT restoration from storage")

	// Get total count for progress tracking
	totalCount, err := rm.storage.SmtStorage().Count(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get SMT node count: %w", err)
	}

	if totalCount == 0 {
		return rm.restoreEmptySmtFromStorage(ctx)
	}

	rm.logger.Info("Found SMT nodes in storage, starting restoration", "totalNodes", totalCount)

	snapshot, err := rm.smtBackend.CreateSnapshot(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create SMT restoration snapshot: %w", err)
	}
	defer snapshot.Discard(ctx)

	const chunkSize = 10000
	offset := 0
	restoredCount := 0

	for {
		// Load chunk of nodes
		nodes, err := rm.storage.SmtStorage().GetChunked(ctx, offset, chunkSize)
		if err != nil {
			return nil, fmt.Errorf("failed to load SMT chunk at offset %d: %w", offset, err)
		}

		if len(nodes) == 0 {
			break // No more data
		}

		// Convert storage nodes to backend leaf inputs. Keys in storage are raw
		// fixed-width SMT keys, which is the format the disk backend will use too.
		leaves := make([]smtbackend.LeafInput, len(nodes))
		for i, node := range nodes {
			leaves[i] = smtbackend.LeafInput{
				Key:   node.Key,
				Value: node.Value,
			}
		}

		result, err := snapshot.AddLeavesClassified(ctx, leaves)
		if err != nil {
			return nil, fmt.Errorf("failed to restore SMT leaves at offset %d: %w", offset, err)
		}
		if err := result.ValidateAllAccepted(len(leaves)); err != nil {
			return nil, fmt.Errorf("failed to restore SMT leaves at offset %d: %w", offset, err)
		}

		restoredCount += len(nodes)
		rm.logger.Info("Restored SMT chunk",
			"offset", offset,
			"chunkSize", len(nodes),
			"restoredCount", restoredCount,
			"totalCount", totalCount,
			"progress", fmt.Sprintf("%.1f%%", float64(restoredCount)/float64(totalCount)*100))

		offset += len(nodes)

		if len(nodes) < chunkSize {
			break // Last chunk
		}
	}

	// Log final state (raw 32-byte root matching UC.IR.h / V2 wire format)
	finalRootHashRaw, err := snapshot.RootHashRaw(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get restored SMT root hash: %w", err)
	}
	finalRootHash := api.HexBytes(finalRootHashRaw)
	rm.logger.Info("SMT restoration complete",
		"restoredNodes", restoredCount,
		"totalNodes", totalCount,
		"finalRootHash", finalRootHash.String())

	if restoredCount != int(totalCount) {
		rm.logger.Warn("SMT restoration count mismatch",
			"expected", totalCount,
			"restored", restoredCount)
	}

	// Verify restored SMT root hash matches latest block's root hash
	latestBlock, err := rm.storage.BlockStorage().GetLatest(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get latest block for SMT verification: %w", err)
	} else if latestBlock == nil {
		rm.logger.Info("No latest block found, skipping SMT verification")
		if err := snapshot.Commit(ctx, smtbackend.CommitMetadata{}); err != nil {
			return nil, fmt.Errorf("failed to commit restored SMT snapshot: %w", err)
		}
		return nil, nil
	} else {
		if !bytes.Equal(finalRootHash, latestBlock.RootHash) {
			rm.logger.Error("SMT restoration verification failed - root hash mismatch",
				"restoredRootHash", finalRootHash.String(),
				"expectedRootHash", latestBlock.RootHash.String(),
				"latestBlockNumber", latestBlock.Index.String())
			return nil, fmt.Errorf("SMT restoration verification failed: restored root hash %s does not match latest block root hash %s",
				finalRootHash.String(), latestBlock.RootHash.String())
		}
		rm.logger.Info("SMT restoration verified successfully - root hash matches latest block",
			"rootHash", finalRootHash.String(),
			"latestBlockNumber", latestBlock.Index.String())

		rm.stateTracker.SetLastSyncedBlock(latestBlock.Index.Int)
	}

	if err := snapshot.Commit(ctx, smtbackend.CommitMetadata{BlockNumber: latestBlock.Index, RootHash: latestBlock.RootHash}); err != nil {
		return nil, fmt.Errorf("failed to commit restored SMT snapshot: %w", err)
	}

	return latestBlock.Index, nil
}

// restoreEmptySmtFromStorage starts from the empty tree when storage holds no SMT nodes. Empty
// rounds store no nodes, so a history of only empty rounds still ends at a finalized block, with
// the empty root: the committed block number is restored from it, as for a restored tree, so a
// later certificate for that block finds the local state at its round.
func (rm *RoundManager) restoreEmptySmtFromStorage(ctx context.Context) (*api.BigInt, error) {
	latestBlock, err := rm.storage.BlockStorage().GetLatest(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get latest block for empty SMT restoration: %w", err)
	}
	emptyRoot, err := rm.smtBackend.RootHashRaw(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get empty SMT root hash: %w", err)
	}
	if latestBlock == nil || !bytes.Equal(emptyRoot, latestBlock.RootHash) {
		rm.logger.Info("No SMT nodes found in storage, starting with empty tree")
		return nil, nil
	}

	snapshot, err := rm.smtBackend.CreateSnapshot(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create empty SMT restoration snapshot: %w", err)
	}
	defer snapshot.Discard(ctx)
	if err := snapshot.Commit(ctx, smtbackend.CommitMetadata{BlockNumber: latestBlock.Index, RootHash: latestBlock.RootHash}); err != nil {
		return nil, fmt.Errorf("failed to commit empty SMT restoration snapshot: %w", err)
	}
	if rm.stateTracker != nil {
		rm.stateTracker.SetLastSyncedBlock(latestBlock.Index.Int)
	}
	rm.logger.Info("No SMT nodes found in storage; latest finalized block has the empty root",
		"latestBlockNumber", latestBlock.Index.String(),
		"rootHash", latestBlock.RootHash.String())
	return latestBlock.Index, nil
}

func (rm *RoundManager) Activate(ctx context.Context) error {
	rm.logger.WithContext(ctx).Info("Activating round manager")

	rm.roundMutex.RLock()
	alreadyActive := rm.activeCancel != nil
	rm.roundMutex.RUnlock()
	if alreadyActive {
		rm.logger.WithContext(ctx).Warn("Round manager already active, deactivating previous activation")
		if err := rm.Deactivate(ctx); err != nil {
			return fmt.Errorf("failed to deactivate previous activation: %w", err)
		}
	}

	activeCtx, activeCancel := context.WithCancel(ctx)
	activated := false
	defer func() {
		if activated {
			return
		}
		activeCancel()
		if err := rm.Deactivate(ctx); err != nil {
			rm.logger.WithContext(ctx).Error("Failed to deactivate after activation failure",
				"error", err.Error())
		}
	}()

	rm.roundMutex.Lock()
	rm.activeCtx = activeCtx
	rm.activeCancel = activeCancel
	rm.precollectorDisabled = false
	if rm.precollectorDone == nil {
		rm.precollectorDone = make(chan struct{})
	}
	rm.roundMutex.Unlock()

	if rm.config.HA.Enabled {
		recoveryResult, err := recoverUnfinalizedBlock(activeCtx, rm.logger, rm.storage, rm.commitmentQueue, !rm.usesDiskSMTBackend())
		if err != nil {
			return fmt.Errorf("failed to recover unfinalized block on activation: %w", err)
		}
		if recoveryResult.Recovered {
			rm.logger.Info("Recovered unfinalized block on HA activation",
				"blockNumber", recoveryResult.BlockNumber.String(),
				"stateCount", len(recoveryResult.StateIDs))

			if err := LoadRecoveredNodesIntoBackend(activeCtx, rm.logger, rm.storage, rm.smtBackend, recoveryResult.BlockNumber, recoveryResult.StateIDs); err != nil {
				return fmt.Errorf("failed to load recovered nodes into SMT: %w", err)
			}
			rm.finalizationMu.Lock()
			rm.publishRecoveredBlock(activeCtx, recoveryResult.BlockNumber)
			rm.finalizationMu.Unlock()
			rm.notifyWaiters()
		}
	}

	switch rm.config.Sharding.Mode {
	case config.ShardingModeStandalone, config.ShardingModeBFTShard:
		if err := rm.bftClient.Start(activeCtx); err != nil {
			return fmt.Errorf("failed to start BFT client: %w", err)
		}
	case config.ShardingModeChild:
		if err := rm.restoreLastAcceptedParentUC(activeCtx); err != nil {
			return fmt.Errorf("failed to restore latest parent UC from child blocks: %w", err)
		}

		latestBlockNumber, err := rm.storage.BlockStorage().GetLatestNumber(activeCtx)
		if err != nil {
			return fmt.Errorf("failed to get latest block number: %w", err)
		}

		var roundNumber *big.Int
		if latestBlockNumber == nil {
			roundNumber = big.NewInt(1)
		} else {
			roundNumber = new(big.Int).Add(latestBlockNumber.Int, big.NewInt(1))
		}

		rm.logger.WithContext(ctx).Info("Starting child shard from database state",
			"latestBlock", latestBlockNumber,
			"nextRound", roundNumber.String())

		if err := rm.StartNewRound(activeCtx, api.NewBigInt(roundNumber), rm.lastReferenceTime()); err != nil {
			return fmt.Errorf("failed to start new round: %w", err)
		}
	default:
		return fmt.Errorf("invalid shard mode: %s", rm.config.Sharding.Mode)
	}

	rm.startCommitmentPrefetcher(activeCtx)
	activated = true
	return nil
}

func (rm *RoundManager) restoreLastAcceptedParentUC(ctx context.Context) error {
	rm.lastAcceptedParentUCRound.Store(0)

	if rm.storage == nil || rm.storage.BlockStorage() == nil {
		return nil
	}

	latestBlock, err := rm.storage.BlockStorage().GetLatest(ctx)
	if err != nil {
		return fmt.Errorf("failed to get latest child block: %w", err)
	}
	if latestBlock == nil || len(latestBlock.UnicityCertificate) == 0 {
		return nil
	}

	parentUC, err := decodeUnicityCertificate(latestBlock.UnicityCertificate)
	if err != nil {
		return fmt.Errorf("failed to decode parent UC from latest child block %s: %w", latestBlock.Index.String(), err)
	}

	rm.lastAcceptedParentUCRound.Store(parentUC.GetRoundNumber())
	if parentUC.InputRecord != nil {
		rm.setReferenceTime(parentUC.InputRecord.Timestamp)
	}
	rm.logger.WithContext(ctx).Info("Restored latest accepted parent UC from child storage",
		"childBlockNumber", latestBlock.Index.String(),
		"parentRound", parentUC.GetRoundNumber())

	return nil
}

func (rm *RoundManager) acceptParentUC(parentUC *types.UnicityCertificate) {
	if parentUC == nil {
		return
	}
	rm.lastAcceptedParentUCRound.Store(parentUC.GetRoundNumber())
	if parentUC.InputRecord != nil {
		rm.setReferenceTime(parentUC.InputRecord.Timestamp)
	}
}

// setReferenceTime records the reference time later rounds will pin. It never
// moves backwards: a stale certificate arriving out of order must not undo a
// newer one.
func (rm *RoundManager) setReferenceTime(referenceTime uint64) {
	for {
		current := rm.referenceTime.Load()
		if referenceTime <= current {
			return
		}
		if rm.referenceTime.CompareAndSwap(current, referenceTime) {
			// A queued request whose deadline this passes expires now, not at the next lookup:
			// a long-poll waiter learns about it without any client poll (in-round entries
			// are exempt, see proofstatus.Tracker.Sweep).
			rm.statusTracker.Sweep()
			return
		}
	}
}

// SetWaitNotifier registers the long-poll wake-up: f is called, without any round manager lock
// held, after a finalization attempt has completed every serving boundary (legacy and retained
// publication, proof-ready cache, pending-hint clearing), and by the status tracker for drops,
// sweeps and resets. It must not block. Call before Start.
func (rm *RoundManager) SetWaitNotifier(f func()) {
	if f == nil {
		rm.waitNotify.Store(nil)
		rm.statusTracker.SetNotify(nil)
		return
	}
	rm.waitNotify.Store(&f)
	rm.statusTracker.SetNotify(f)
}

// notifyWaiters is called after the serving boundary of a finalization path.
func (rm *RoundManager) notifyWaiters() {
	if f := rm.waitNotify.Load(); f != nil {
		(*f)()
	}
}

// lastReferenceTime returns the reference time a round started now would pin.
func (rm *RoundManager) lastReferenceTime() uint64 {
	return rm.referenceTime.Load()
}

// CurrentReferenceTime implements Manager.
func (rm *RoundManager) CurrentReferenceTime() uint64 {
	return rm.lastReferenceTime()
}

func (rm *RoundManager) lastAcceptedParentUC() uint64 {
	return rm.lastAcceptedParentUCRound.Load()
}

func decodeUnicityCertificate(raw api.HexBytes) (*types.UnicityCertificate, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("unicity certificate is empty")
	}

	var uc types.UnicityCertificate
	if err := types.Cbor.Unmarshal(raw, &uc); err != nil {
		return nil, fmt.Errorf("failed to unmarshal UC: %w", err)
	}

	return &uc, nil
}

func (rm *RoundManager) Deactivate(ctx context.Context) error {
	rm.logger.WithContext(ctx).Info("Deactivating round manager")

	var cp *childPrecollector
	rm.roundMutex.Lock()
	rm.precollectorDisabled = true
	if rm.precollectorDone != nil {
		close(rm.precollectorDone)
		rm.precollectorDone = nil
	}
	cp = rm.precollector
	rm.precollector = nil
	activeCancel := rm.activeCancel
	rm.activeCancel = nil
	rm.activeCtx = nil
	rm.roundMutex.Unlock()

	if activeCancel != nil {
		activeCancel()
	}
	if cp != nil {
		cp.Stop()
	}
	rm.stopCommitmentPrefetcher()
	if rm.bftClient != nil {
		rm.bftClient.Stop()
	}
	rm.roundWG.Wait()

	rm.roundMutex.Lock()
	rm.currentRound = nil
	rm.roundMutex.Unlock()
	rm.clearProofPending()
	// this node no longer answers for the queue: forget what it admitted
	rm.statusTracker.Reset()

	return nil
}

func (rm *RoundManager) usesActivePrecollector() bool {
	if !rm.config.Storage.UseRedisForCommitments {
		return false
	}

	switch rm.config.Sharding.Mode {
	case config.ShardingModeStandalone, config.ShardingModeBFTShard:
		return true
	default:
		return false
	}
}

func (rm *RoundManager) discardActivePrecollector(ctx context.Context) bool {
	if !rm.usesActivePrecollector() {
		return false
	}

	var cp *childPrecollector
	rm.roundMutex.Lock()
	cp = rm.precollector
	rm.precollector = nil
	rm.roundMutex.Unlock()

	if cp != nil {
		cp.Stop()
		rm.clearProofPending()
		rm.resetRedisPendingSweep(ctx)
		return true
	}
	return false
}

func (rm *RoundManager) resetRedisPendingSweep(ctx context.Context) {
	cs, ok := rm.commitmentQueue.(pendingSweepResetter)
	if !ok {
		return
	}

	restartPrefetcher := rm.stopCommitmentPrefetcherAndWait()
	rm.drainCommitmentStream()
	cs.ResetPendingSweep()
	if restartPrefetcher {
		rm.startCommitmentPrefetcher(ctx)
	}
}

// signalRedisPendingSweepReset only resets the Redis PEL cursor. This path runs
// under roundMutex and already owns the incoming precollected batch, so it must
// not stop or drain the shared commitment prefetcher.
func (rm *RoundManager) signalRedisPendingSweepReset() {
	cs, ok := rm.commitmentQueue.(pendingSweepResetter)
	if !ok {
		return
	}
	cs.ResetPendingSweep()
}

func (rm *RoundManager) drainCommitmentStream() int {
	drained := 0
	for {
		select {
		case _, ok := <-rm.commitmentStream:
			if !ok {
				return drained
			}
			drained++
		default:
			return drained
		}
	}
}

// startActivePrecollectorIfNeeded starts the next-round precollector for
// standalone/bft-shard only after processRound has finished the fixed collect
// window, so it is the sole reader of commitmentStream while BFT is pending.
func (rm *RoundManager) startActivePrecollectorIfNeeded(ctx context.Context, round *Round) {
	if !rm.usesActivePrecollector() {
		return
	}

	rm.roundMutex.Lock()
	if rm.precollector != nil ||
		rm.precollectorDisabled ||
		rm.currentRound != round ||
		round == nil ||
		round.Snapshot == nil {
		rm.roundMutex.Unlock()
		return
	}

	precollectorCtx := ctx
	if rm.activeCtx != nil {
		precollectorCtx = rm.activeCtx
	}
	rm.startPrecollectorLocked(precollectorCtx, round.Snapshot, incrementRoundNumber(round.Number))
	rm.roundMutex.Unlock()
}

// startPrecollectorLocked forks the base snapshot and starts the precollector on
// the owned fork. The fork is taken under roundMutex so the base snapshot cannot
// be discarded while the precollector forks it. Caller must hold roundMutex; on
// fork failure the precollector is not started.
func (rm *RoundManager) startPrecollectorLocked(ctx context.Context, base smtbackend.Snapshot, blockNumber *api.BigInt) {
	forked, err := base.Fork(ctx)
	if err != nil {
		rm.logger.WithContext(ctx).Error("Failed to fork precollector snapshot", "error", err.Error())
		return
	}
	cp := rm.newActivePrecollector(blockNumber)
	rm.precollector = cp
	cp.Start(ctx, forked)
}

func (rm *RoundManager) newActivePrecollector(blockNumber *api.BigInt) *childPrecollector {
	cp := newChildPrecollector(
		rm.commitmentStream,
		rm.resolveDroppedCommitments,
		rm.logger,
		rm.config.Processing.MaxCommitmentsPerRound,
		rm.markProofsPending,
		blockNumber,
		"",
		rm.stageProposedCommitments,
	)
	return cp
}

func (rm *RoundManager) collectMiniBatchSize() int {
	if rm == nil || rm.config == nil || rm.config.Processing.CollectMiniBatchSize <= 0 {
		return defaultMiniBatchSize
	}
	return rm.config.Processing.CollectMiniBatchSize
}

func (rm *RoundManager) advancePrecollectorForHandoff(cp *childPrecollector, referenceTime uint64) (*preCollectionResult, error) {
	return cp.AdvanceRound(referenceTime)
}

func validatePrecollectorBlockNumber(preResult *preCollectionResult, roundNumber *api.BigInt) error {
	if preResult == nil || !preResult.recordsStaged {
		return nil
	}
	if preResult.blockNumber == nil || preResult.blockNumber.Int == nil {
		return fmt.Errorf("precollector staged records without a block number")
	}
	if roundNumber == nil || roundNumber.Int == nil {
		return fmt.Errorf("precollector staged records for block %s cannot start a nil round", preResult.blockNumber.String())
	}
	if preResult.blockNumber.Cmp(roundNumber.Int) != 0 {
		return fmt.Errorf("precollector staged records for block %s cannot start round %s", preResult.blockNumber.String(), roundNumber.String())
	}
	return nil
}

// StartNextRoundFromPrecollector starts the next standalone/bft-shard round
// from the active precollector snapshot. If precollection is disabled or no
// precollector is available, it falls back to the fixed collect path.
func (rm *RoundManager) StartNextRoundFromPrecollector(ctx context.Context, roundNumber *api.BigInt, referenceTime uint64) error {
	if !rm.usesActivePrecollector() {
		return rm.StartNewRound(ctx, roundNumber, referenceTime)
	}

	rm.roundMutex.RLock()
	cpExists := rm.precollector != nil
	precollectorDone := rm.precollectorDone
	precollectorDisabled := rm.precollectorDisabled
	rm.roundMutex.RUnlock()

	if precollectorDisabled {
		return nil
	}

	if cpExists {
		if err := rm.waitBeforePrecollectorHandoff(ctx, precollectorDone); err != nil {
			if errors.Is(err, ErrDeactivated) {
				return nil
			}
			return err
		}
	}

	rm.roundMutex.RLock()
	cp := rm.precollector
	precollectorDisabled = rm.precollectorDisabled
	rm.roundMutex.RUnlock()

	if precollectorDisabled {
		return nil
	}
	if cp == nil {
		return rm.StartNewRound(ctx, roundNumber, referenceTime)
	}

	advanceStart := time.Now()
	preResult, err := rm.advancePrecollectorForHandoff(cp, referenceTime)
	advanceDuration := time.Since(advanceStart)
	if err != nil {
		rm.roundMutex.RLock()
		precollectorDisabled = rm.precollectorDisabled
		rm.roundMutex.RUnlock()
		if precollectorDisabled {
			return nil
		}

		rm.logger.WithContext(ctx).Warn("Failed to advance precollector, falling back to fixed collect round",
			"error", err.Error(),
			"advanceDuration", advanceDuration.String())
		// The precollector failed to hand off; discard it here so a fresh one
		// can start. StartNewRound only discards when abandoning a pending
		// round, which is not the case on the post-finalization fallback path.
		rm.discardActivePrecollector(ctx)
		return rm.StartNewRound(ctx, roundNumber, referenceTime)
	}

	if err := validatePrecollectorBlockNumber(preResult, roundNumber); err != nil {
		preResult.snapshot.Discard(ctx)
		return err
	}
	if err := preResult.snapshot.SetCommitTarget(ctx, rm.smtBackend); err != nil {
		preResult.snapshot.Discard(ctx)
		return fmt.Errorf("failed to set precollector commit target: %w", err)
	}
	if err := rm.StartNewRoundWithSnapshot(ctx, roundNumber, referenceTime, preResult.snapshot, preResult.commitments, preResult.leaves, preResult.recordsStaged, preResult.proposalID); err != nil {
		if errors.Is(err, ErrDeactivated) {
			return nil
		}
		return err
	}
	return nil
}

func incrementRoundNumber(roundNumber *api.BigInt) *api.BigInt {
	if roundNumber == nil || roundNumber.Int == nil {
		return nil
	}
	return api.NewBigInt(new(big.Int).Add(roundNumber.Int, big.NewInt(1)))
}

func (rm *RoundManager) waitBeforePrecollectorHandoff(ctx context.Context, done <-chan struct{}) error {
	grace := rm.config.Processing.PrecollectorGracePeriod
	if grace <= 0 {
		return nil
	}

	timer := time.NewTimer(grace)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return ErrDeactivated
	}
}

func (rm *RoundManager) startCommitmentPrefetcher(ctx context.Context) {
	rm.streamMutex.Lock()
	defer rm.streamMutex.Unlock()

	if rm.prefetchCancel != nil {
		rm.logger.WithContext(ctx).Warn("Commitment prefetcher already running, ignoring start")
		return
	}

	prefetcherCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	rm.prefetchCancel = cancel
	rm.prefetchDone = done

	if rm.config.Storage.UseRedisForCommitments {
		if cs, ok := rm.commitmentQueue.(*redis.CommitmentStorage); ok {
			cs.ResetPendingSweep()
		}
		rm.logger.WithContext(ctx).Info("Starting Redis commitment streamer")
		rm.wg.Go(func() {
			defer close(done)
			rm.redisCommitmentStreamer(prefetcherCtx)
		})
	} else {
		rm.logger.WithContext(ctx).Info("Starting MongoDB commitment prefetcher")
		rm.lastFetchedID = ""
		rm.wg.Go(func() {
			defer close(done)
			rm.commitmentPrefetcher(prefetcherCtx)
		})
	}
}

func (rm *RoundManager) stopCommitmentPrefetcher() {
	rm.stopCommitmentPrefetcherAndWait()
}

func (rm *RoundManager) stopCommitmentPrefetcherAndWait() bool {
	rm.streamMutex.Lock()
	if rm.prefetchCancel == nil {
		rm.streamMutex.Unlock()
		rm.logger.Warn("stopCommitmentPrefetcher called but no prefetcher running")
		return false
	}
	cancel := rm.prefetchCancel
	done := rm.prefetchDone
	rm.prefetchCancel = nil
	rm.prefetchDone = nil
	rm.streamMutex.Unlock()

	cancel()
	if done != nil {
		<-done
	}
	return true
}

// newProofViewCatalog is the production constructor of the retained-view catalog. The catalog owns
// every read view the publisher retains from the backend, so the backend's O(1) total of the
// retained bytes of its open views (both the memory and the RocksDB backend provide it) replaces the
// linear sum over the views; backends without it use the correct linear fallback.
func newProofViewCatalog(limits proofview.Limits, be smtbackend.Backend) (*proofview.Catalog, error) {
	return proofview.NewCatalog(limits, proofview.AccountantFor(be))
}

// initProofViews creates the retained-view catalog and connects it to finalization
// and to the BFT client's proof material. Backends which cannot retain read views
// simply leave consolidation proof views unavailable.
func (rm *RoundManager) initProofViews(cfg *config.Config, client *bft.BFTClientImpl) error {
	if cfg.BFT.ShardConf == nil {
		return nil
	}
	limits, err := proofview.LimitsFromConfig(cfg.SMT)
	if err != nil {
		return fmt.Errorf("invalid proof view retention limits: %w", err)
	}
	catalog, err := newProofViewCatalog(limits, rm.smtBackend)
	if err != nil {
		return fmt.Errorf("failed to create proof view catalog: %w", err)
	}
	rm.proofPub = proofpub.New(catalog, rm.smtBackend, client.ProofTopology(), rm.logger)
	if rm.proofPub == nil {
		_ = catalog.Close()
		return nil
	}
	rm.proofPub.SetSealVerifier(client.SealVerifier)
	rm.proofPub.SetNotify(rm.notifyWaiters)
	client.SetProofMaterialSink(rm.proofPub)
	return nil
}

// ProofViewPublisher returns the retained-view publisher (nil if unsupported).
func (rm *RoundManager) ProofViewPublisher() *proofpub.Publisher { return rm.proofPub }

// ProofViewCatalog returns the retained-view catalog (nil if unsupported).
func (rm *RoundManager) ProofViewCatalog() *proofview.Catalog { return rm.proofPub.Catalog() }

// publishStartupView publishes the validated current local state after recovery:
// the latest finalized block, if the restored backend is exactly at its root.
// History is not rebuilt from storage.
func (rm *RoundManager) publishStartupView(ctx context.Context) {
	if rm.proofPub == nil || rm.storage == nil || rm.storage.BlockStorage() == nil {
		return
	}
	latest, err := rm.storage.BlockStorage().GetLatest(ctx)
	if err != nil || latest == nil {
		if err != nil {
			rm.logger.WithContext(ctx).Warn("Cannot load latest block to publish proof view", "error", err.Error())
		}
		return
	}
	rm.proofPub.EnsurePublishedAtStartup(ctx, latest)
	rm.notifyWaiters()
	// crash leftovers and views of the history written by earlier versions
	rm.pruneSupersededViews(ctx, latest, partitionViewPruneBatchesOnStartup)
}

const (
	// partitionViewPruneBatch is the number of block documents cleaned per storage call.
	partitionViewPruneBatch = 64
	// partitionViewPruneWindow is the number of heights behind a finalized block which its
	// finalization cleans with one update.
	partitionViewPruneWindow = 256
	// partitionViewPruneBatchesOnStartup bounds the startup sweep of crash leftovers and of the
	// history written before views were pruned; what remains is cleaned by the following runs.
	partitionViewPruneBatchesOnStartup = 256
	partitionViewPruneTimeout          = 10 * time.Second
)

// pruneSupersededViews removes the partition views stored with blocks below the given durably
// finalized block: only the latest finalized block keeps its attachment (an in-flight finalizing
// candidate is above it and untouched). It runs only after the new finalized state is durable, also
// when that block has no view of its own, and uses the finalized height as the cutoff. A failure is
// counted and logged but never fails the caller; the next run starts from the same cutoff rule and
// retries. Extra copies left by a crash are harmless.
func (rm *RoundManager) pruneSupersededViews(ctx context.Context, finalized *models.Block, maxBatches int) {
	if rm.storage == nil || rm.storage.BlockStorage() == nil || finalized == nil || finalized.Index == nil {
		return
	}
	pruner, ok := rm.storage.BlockStorage().(partitionViewPruner)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), partitionViewPruneTimeout)
	defer cancel()
	for i := 0; i < maxBatches; i++ {
		n, err := pruner.PrunePartitionViews(ctx, finalized.Index, partitionViewPruneBatch)
		if err != nil {
			metrics.PartitionViewPruneTotal.WithLabelValues("error").Inc()
			rm.logger.WithContext(ctx).Warn("Cleaning superseded partition views failed; it is retried later",
				"blockNumber", finalized.Index.String(), "error", err.Error())
			return
		}
		metrics.PartitionViewPruneTotal.WithLabelValues("ok").Inc()
		metrics.PartitionViewPrunedBlocksTotal.Add(float64(n))
		if n < partitionViewPruneBatch {
			return
		}
	}
}

// pruneRecentViews is the cleanup of a finalization: one indexed update clearing the views of the
// blocks right behind the durably finalized one. A failure is counted and logged, never returned;
// the next finalization or the startup sweep cleans what it left.
func (rm *RoundManager) pruneRecentViews(ctx context.Context, finalized *models.Block) {
	if rm.storage == nil || rm.storage.BlockStorage() == nil || finalized == nil || finalized.Index == nil {
		return
	}
	pruner, ok := rm.storage.BlockStorage().(partitionViewPruner)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), partitionViewPruneTimeout)
	defer cancel()
	n, err := pruner.PruneRecentPartitionViews(ctx, finalized.Index, partitionViewPruneWindow)
	if err != nil {
		metrics.PartitionViewPruneTotal.WithLabelValues("error").Inc()
		rm.logger.WithContext(ctx).Warn("Cleaning superseded partition views failed; it is retried later",
			"blockNumber", finalized.Index.String(), "error", err.Error())
		return
	}
	metrics.PartitionViewPruneTotal.WithLabelValues("ok").Inc()
	metrics.PartitionViewPrunedBlocksTotal.Add(float64(n))
}

// publishRecoveredBlock publishes a block finalized by recovery once the backend and
// storage agree on it. The caller holds finalizationMu (commit ordering). If the block
// cannot be published, latest is invalidated rather than left at an older block. It does not
// signal long-poll waiters: the callers do, after their own completion (clearing the pending
// markers, releasing finalizationMu), also when there is no retained publisher.
func (rm *RoundManager) publishRecoveredBlock(ctx context.Context, blockNumber *api.BigInt) {
	if rm.proofPub == nil || blockNumber == nil {
		return
	}
	block, err := rm.storage.BlockStorage().GetByNumber(ctx, blockNumber)
	if err != nil || block == nil {
		rm.logger.WithContext(ctx).Warn("Recovered block cannot be loaded for proof view publication",
			"blockNumber", blockNumber.String())
		rm.proofPub.InvalidateLatest(blockNumber)
		return
	}
	rm.proofPub.PublishFinalized(ctx, block)
	rm.pruneRecentViews(ctx, block)
}

// newStatusTracker creates the proof status tracker with the default bounds.
func newStatusTracker() *proofstatus.Tracker {
	return proofstatus.New(proofstatus.Config{})
}

// commitmentDeadline is the effective deadline (reference-time seconds) of a queued request;
// requests without one never expire by deadline.
func commitmentDeadline(c *models.CertificationRequest) uint64 {
	if c.EffectiveTimeout != 0 {
		return c.EffectiveTimeout
	}
	if c.CertificationData.ExpiresAt != nil {
		return *c.CertificationData.ExpiresAt
	}
	return math.MaxUint64
}

// BeginRequestAdmission tracks a submission across the queue write.
func (rm *RoundManager) BeginRequestAdmission(stateID api.StateID, deadline uint64) (bool, func(uint64)) {
	return rm.statusTracker.BeginAdmission(stateID, deadline)
}

// ProofStatus is the unauthenticated hint for a state ID without a proof: pending,
// expired or unknown. O(1), no I/O. The sets are per node and volatile: a node which did
// not admit the request, or restarted, answers unknown.
func (rm *RoundManager) ProofStatus(stateID api.StateID) api.ProofStatus {
	return rm.statusTracker.Status(stateID)
}

// clearStaleAdmissionMarks clears hints for copies of finalized states, without
// racing with another round's in-flight marks.
func (rm *RoundManager) clearStaleAdmissionMarks(dropped []interfaces.CertificationRequestAck) {
	if len(dropped) == 0 {
		return
	}
	rm.proofCacheMu.RLock()
	defer rm.proofCacheMu.RUnlock()
	for _, d := range dropped {
		if _, inRound := rm.proofPending[d.StateID.String()]; !inRound {
			rm.statusTracker.ClearPending(d.StateID)
		}
	}
}

// SetTestHookBeforeProofViewPublish installs a function run between disk finalization in storage
// and proof-view publication. For tests only.
func (rm *RoundManager) SetTestHookBeforeProofViewPublish(f func()) {
	if f == nil {
		rm.testHookBeforeProofViewPublish.Store(nil)
		return
	}
	rm.testHookBeforeProofViewPublish.Store(&f)
}
