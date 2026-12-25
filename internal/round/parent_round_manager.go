package round

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"sync/atomic"
	"time"

	"github.com/unicitynetwork/bft-go-base/types"

	"github.com/unicitynetwork/aggregator-go/internal/bft"
	"github.com/unicitynetwork/aggregator-go/internal/config"
	"github.com/unicitynetwork/aggregator-go/internal/events"
	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/metrics"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/smt"
	smtbackend "github.com/unicitynetwork/aggregator-go/internal/smt/backend"
	"github.com/unicitynetwork/aggregator-go/internal/storage/interfaces"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// ParentRound represents a single aggregation round for parent aggregator
type ParentRound struct {
	Number    *api.BigInt
	StartTime time.Time
	State     RoundState
	// ReferenceTime is the reference time the round was started with. Its proposal carries this one,
	// also when a newer certificate arrives while the round is processed.
	ReferenceTime uint64
	// CollectUntil is when the round stops collecting shard updates and is proposed.
	CollectUntil time.Time
	// ctx ends when the round is replaced or the manager is deactivated, and not when the round has
	// been processed: the BFT client still sends the certification request after it has returned.
	ctx          context.Context
	cancel       context.CancelFunc
	Finalized    bool                            // The block of this round is finalized
	ShardUpdates map[int]*models.ShardRootUpdate // Latest update per shard path (key is shard ID)
	Block        *models.Block

	// SMT snapshot for this round - allows accumulating shard changes before committing
	Snapshot *smt.ThreadSafeSmtSnapshot
	BaseRoot api.HexBytes // Root of the snapshot before the shard updates of this round

	// Store processed data for persistence during FinalizeBlock
	ProcessedShardUpdates map[int]*models.ShardRootUpdate // Shard updates that were actually processed into the parent SMT

	// Timing metrics for this round
	ProcessingTime   time.Duration
	ProposalTime     time.Time // When block was proposed to BFT
	FinalizationTime time.Time // When block was actually finalized
}

// ParentRoundManager handles round processing for parent aggregator mode
type ParentRoundManager struct {
	config     *config.Config
	logger     *logger.Logger
	storage    interfaces.Storage
	parentSMT  *smt.ThreadSafeSMT
	smtBackend *smtbackend.MemoryBackend
	bftClient  bft.BFTClient
	eventBus   *events.EventBus

	// Round management
	currentRound *ParentRound
	earlyUpdates map[int]*models.ShardRootUpdate // submitted while the activation has no round yet
	roundMutex   sync.RWMutex
	stopChan     chan struct{}
	wg           sync.WaitGroup
	roundWG      sync.WaitGroup
	activeCtx    context.Context
	activeCancel context.CancelFunc

	// Metrics
	totalRounds       int64
	totalShardUpdates int64

	ready atomic.Bool
	// behindCertified is set while proposals are refused because the local state is not the certified one.
	behindCertified atomic.Bool
	// proposalMutex orders the writes of stored proposals.
	proposalMutex sync.Mutex
	// snapshotMutex is held while leaves are added to a snapshot of parentSMT, and while parentSMT is
	// changed. Adding leaves reads the root of parentSMT, and a certificate can change it meanwhile.
	snapshotMutex sync.Mutex

	// referenceTime is the BFT seal timestamp the next round will pin; see
	// RoundManager.referenceTime.
	referenceTime atomic.Uint64
}

// setReferenceTime records the reference time later rounds will pin. It never
// moves backwards.
func (prm *ParentRoundManager) setReferenceTime(referenceTime uint64) {
	for {
		current := prm.referenceTime.Load()
		if referenceTime <= current {
			return
		}
		if prm.referenceTime.CompareAndSwap(current, referenceTime) {
			return
		}
	}
}

// lastReferenceTime returns the reference time a round started now would pin.
func (prm *ParentRoundManager) lastReferenceTime() uint64 {
	return prm.referenceTime.Load()
}

// CurrentReferenceTime implements Manager.
func (prm *ParentRoundManager) CurrentReferenceTime() uint64 {
	return prm.lastReferenceTime()
}

const parentRoundRetryDelay = 1 * time.Second

// NewParentRoundManager creates a new parent round manager
func NewParentRoundManager(
	ctx context.Context,
	cfg *config.Config,
	logger *logger.Logger,
	storage interfaces.Storage,
	luc *types.UnicityCertificate,
	eventBus *events.EventBus,
	threadSafeSmt *smt.ThreadSafeSMT,
	trustBaseProvider interfaces.TrustBaseProvider,
) (*ParentRoundManager, error) {
	prm := &ParentRoundManager{
		config:     cfg,
		logger:     logger,
		storage:    storage,
		parentSMT:  threadSafeSmt,
		smtBackend: smtbackend.NewMemoryBackend(threadSafeSmt),
		stopChan:   make(chan struct{}),
		eventBus:   eventBus,
	}

	if prm.storage != nil && prm.storage.SmtStorage() != nil {
		metrics.SetSMTNodesPersistedCountFunc(func(countCtx context.Context) (int64, error) {
			return prm.storage.SmtStorage().EstimatedCount(countCtx)
		})
	}

	// Create BFT client (same logic as regular RoundManager)
	if cfg.BFT.Enabled {
		var err error
		prm.bftClient, err = bft.NewBFTClient(ctx, &cfg.BFT, prm, trustBaseProvider, luc, logger, eventBus)
		if err != nil {
			return nil, fmt.Errorf("failed to create BFT client: %w", err)
		}
	} else {
		// Calculate initial block number like regular round manager
		nextBlockNumber := api.NewBigInt(nil)
		lastBlockNumber := api.NewBigInt(big.NewInt(0))
		if storage != nil && storage.BlockStorage() != nil {
			var err error
			lastBlockNumber, err = storage.BlockStorage().GetLatestNumber(ctx)
			if err != nil {
				return nil, fmt.Errorf("failed to fetch latest block number: %w", err)
			}
			if lastBlockNumber == nil {
				lastBlockNumber = api.NewBigInt(big.NewInt(0))
			}
		}
		nextBlockNumber.Add(lastBlockNumber.Int, big.NewInt(1))
		prm.bftClient = bft.NewBFTClientStub(logger, prm, nextBlockNumber, cfg.BFT.StubDelay)
	}

	return prm, nil
}

// Start performs initialization (called once at startup)
// Note: SMT reconstruction is done in Activate() when the node becomes leader
func (prm *ParentRoundManager) Start(ctx context.Context) error {
	prm.logger.WithContext(ctx).Info("Starting Parent Round Manager",
		"collectPhaseDuration", prm.config.Sharding.ParentCollectPhaseDuration.String())

	prm.logger.WithContext(ctx).Info("Parent Round Manager started successfully")
	return nil
}

// Stop gracefully stops the parent round manager (called once at shutdown)
func (prm *ParentRoundManager) Stop(ctx context.Context) error {
	prm.logger.WithContext(ctx).Info("Stopping Parent Round Manager")

	// Deactivate first
	if err := prm.Deactivate(ctx); err != nil {
		prm.logger.WithContext(ctx).Error("Failed to deactivate Parent Round Manager", "error", err.Error())
	}

	// Wait for goroutines to finish
	prm.wg.Wait()

	prm.logger.WithContext(ctx).Info("Parent Round Manager stopped successfully")
	return nil
}

// CheckParentHealth implements the round.Manager interface for parent mode.
func (prm *ParentRoundManager) CheckParentHealth(ctx context.Context) error {
	return nil
}

// SubmitShardRoot accepts shard root updates during the current round
func (prm *ParentRoundManager) SubmitShardRoot(ctx context.Context, update *models.ShardRootUpdate) error {
	prm.roundMutex.Lock()
	defer prm.roundMutex.Unlock()

	if prm.activeCtx == nil {
		return fmt.Errorf("no active round to accept shard root update")
	}
	if prm.currentRound == nil {
		// A stored proposal was sent again after a restart. The next round starts with its certificate.
		if prm.earlyUpdates == nil {
			prm.earlyUpdates = make(map[int]*models.ShardRootUpdate)
		}
		prm.earlyUpdates[update.ShardID] = update
		prm.totalShardUpdates++
		return nil
	}

	shardKey := update.ShardID
	prm.currentRound.ShardUpdates[shardKey] = update
	prm.totalShardUpdates++

	prm.logger.WithContext(ctx).Debug("Shard root update accepted",
		"roundNumber", prm.currentRound.Number.String(),
		"shardID", update.ShardID,
		"rootHash", update.RootHash.String(),
		"totalShards", len(prm.currentRound.ShardUpdates))

	return nil
}

// StartNewRound begins a new aggregation round. It creates the round and returns; the round is
// processed in the background. The BFT client calls it from its certificate handler, and processing
// ends in a certification request, which waits for that handler to return.
func (prm *ParentRoundManager) StartNewRound(ctx context.Context, roundNumber *api.BigInt, referenceTime uint64) error {
	prm.setReferenceTime(referenceTime)
	activeCtx, round, err := prm.beginRound(ctx, roundNumber, referenceTime)
	if err != nil || round == nil {
		return err
	}
	go func() {
		defer prm.roundWG.Done()
		if err := prm.runRound(activeCtx, round); err != nil && !errors.Is(err, context.Canceled) {
			prm.logger.WithContext(activeCtx).Error("Parent round failed",
				"roundNumber", round.Number.String(),
				"error", err.Error())
		}
	}()
	return nil
}

// StartNextRoundFromPrecollector exists to satisfy the BFT RoundManager
// interface. Parent mode keeps its existing collect behavior.
func (prm *ParentRoundManager) StartNextRoundFromPrecollector(ctx context.Context, roundNumber *api.BigInt, referenceTime uint64) error {
	return prm.StartNewRound(ctx, roundNumber, referenceTime)
}

// beginRound makes a new round the current one, stops the one it replaces, and returns the new round
// with the context of the activation. It returns no round if this one or a later one is already in
// progress. For a returned round, the caller must call runRound and then roundWG.Done.
func (prm *ParentRoundManager) beginRound(ctx context.Context, roundNumber *api.BigInt, referenceTime uint64) (context.Context, *ParentRound, error) {
	prm.roundMutex.Lock()
	defer prm.roundMutex.Unlock()
	if prm.activeCtx == nil {
		return nil, nil, ErrDeactivated
	}

	previous := prm.currentRound
	if previous != nil {
		// The same round is started again only for a newer reference time: a proposal with the old one
		// would be refused as stale.
		order := previous.Number.Cmp(roundNumber.Int)
		if order > 0 || (order == 0 && previous.ReferenceTime >= referenceTime) {
			prm.logger.WithContext(ctx).Debug("Skipping duplicate round start",
				"requestedRound", roundNumber.String(),
				"currentRound", previous.Number.String())
			return nil, nil, nil
		}
	}

	now := time.Now()
	collectUntil := now.Add(prm.config.Sharding.ParentCollectPhaseDuration)
	shardUpdates := make(map[int]*models.ShardRootUpdate)
	if previous != nil {
		// The BFT client checks this context under the lock its certificate handler holds while it
		// starts a round, so a replaced round cannot submit its proposal over the one of its successor.
		previous.cancel()
		// The updates of a round that was not finalized, for example because it timed out, are not
		// committed. Take them over, except where the shard has submitted a newer one. Its collect
		// phase counts too: a new one for every repeat certificate could put off the proposal forever.
		if !previous.Finalized {
			collectUntil = previous.CollectUntil
			for shardKey, update := range previous.ProcessedShardUpdates {
				shardUpdates[shardKey] = update
			}
		}
		for shardKey, update := range previous.ShardUpdates {
			shardUpdates[shardKey] = update
		}
	}

	for shardKey, update := range prm.earlyUpdates {
		shardUpdates[shardKey] = update
	}
	prm.earlyUpdates = nil

	roundCtx, cancel := context.WithCancel(prm.activeCtx)
	snapshot := prm.parentSMT.CreateSnapshot()
	round := &ParentRound{
		Number:        roundNumber,
		StartTime:     now,
		State:         RoundStateCollecting,
		ReferenceTime: referenceTime,
		CollectUntil:  collectUntil,
		ctx:           roundCtx,
		cancel:        cancel,
		ShardUpdates:  shardUpdates,
		Snapshot:      snapshot,
		BaseRoot:      snapshot.GetRootHashRaw(),
	}
	prm.currentRound = round
	prm.roundWG.Add(1)

	prm.logger.WithContext(ctx).Info("Parent round started",
		"roundNumber", roundNumber.String(),
		"collectPhaseDuration", time.Until(collectUntil).String())
	return prm.activeCtx, round, nil
}

// runRound collects shard updates until the end of the collect phase and then proposes the round. It
// retries until the proposal is submitted or the round is stopped. It returns an error only when the
// activation, whose context is activeCtx, has ended; a round that was replaced is not a failure.
func (prm *ParentRoundManager) runRound(activeCtx context.Context, round *ParentRound) error {
	stopped := func() error {
		if err := activeCtx.Err(); err != nil {
			return err
		}
		prm.logger.WithContext(activeCtx).Info("Parent round was replaced, stopping its processing",
			"roundNumber", round.Number.String())
		return nil
	}

	select {
	case <-round.ctx.Done():
		return stopped()
	case <-time.After(time.Until(round.CollectUntil)):
	}

	prm.roundMutex.Lock()
	if round.ctx.Err() != nil {
		prm.roundMutex.Unlock()
		return stopped()
	}
	round.State = RoundStateProcessing
	// Updates submitted from now on belong to the next round.
	round.ProcessedShardUpdates = round.ShardUpdates
	round.ShardUpdates = make(map[int]*models.ShardRootUpdate)
	prm.roundMutex.Unlock()

	for {
		err := prm.processRound(round.ctx, round)
		if err == nil {
			return nil
		}
		if round.ctx.Err() != nil {
			return stopped()
		}
		prm.logger.WithContext(activeCtx).Error("Parent round processing failed, retrying",
			"roundNumber", round.Number.String(),
			"error", err.Error())

		select {
		case <-round.ctx.Done():
			return stopped()
		case <-time.After(parentRoundRetryDelay):
		}
	}
}

// processRound processes a specific round
func (prm *ParentRoundManager) processRound(ctx context.Context, round *ParentRound) error {
	startTime := time.Now()

	prm.logger.WithContext(ctx).Info("Processing parent round",
		"roundNumber", round.Number.String(),
		"shardCount", len(round.ProcessedShardUpdates))

	var parentRootHash api.HexBytes
	if len(round.ProcessedShardUpdates) == 0 {
		parentRootHash = round.Snapshot.GetRootHashRaw()
		prm.logger.WithContext(ctx).Info("Empty parent round, using current SMT root hash",
			"rootHash", parentRootHash.String())
	} else {
		smtStart := time.Now()
		if err := prm.addShardLeaves(round.Snapshot, round.ProcessedShardUpdates); err != nil {
			metrics.SMTAddLeavesDuration.Observe(time.Since(smtStart).Seconds())
			return fmt.Errorf("failed to add shard leaves to parent SMT snapshot: %w", err)
		}
		metrics.SMTAddLeavesDuration.Observe(time.Since(smtStart).Seconds())

		parentRootHash = round.Snapshot.GetRootHashRaw()
		prm.logger.WithContext(ctx).Info("Added shard updates to parent SMT snapshot",
			"shardCount", len(round.ProcessedShardUpdates),
			"newRootHash", parentRootHash.String())
	}

	var previousBlockHash api.HexBytes
	if round.Number.Cmp(big.NewInt(1)) > 0 {
		prevBlockNumber := api.NewBigInt(nil)
		prevBlockNumber.Set(round.Number.Int)
		prevBlockNumber.Sub(prevBlockNumber.Int, big.NewInt(1))

		prevBlock, err := prm.storage.BlockStorage().GetByNumber(ctx, prevBlockNumber)
		if err != nil {
			return fmt.Errorf("failed to get previous block %s: %w", prevBlockNumber.String(), err)
		}
		if prevBlock == nil {
			// A round that timed out leaves a gap in the block numbers: the proposal
			// extends the latest finalized block.
			latestBlock, err := prm.storage.BlockStorage().GetLatest(ctx)
			if err != nil {
				return fmt.Errorf("failed to get latest block: %w", err)
			}
			if latestBlock != nil && latestBlock.Index.Cmp(round.Number.Int) < 0 {
				prevBlock = latestBlock
			}
		}
		if prevBlock != nil {
			previousBlockHash = prevBlock.RootHash
		}
	}

	block := models.NewBlock(
		round.Number,
		prm.config.Chain.ID,
		0,
		prm.config.Chain.Version,
		prm.config.Chain.ForkID,
		parentRootHash,
		previousBlockHash,
		nil,
		round.ReferenceTime,
	)
	block.ProposalBaseRoot = round.BaseRoot
	if err := prm.storeProposal(ctx, block, round.ProcessedShardUpdates); err != nil {
		return err
	}

	// The certificate can arrive, and the block be finalized, before CertificationRequest returns.
	// Everything FinalizeBlock reads is set before that.
	prm.roundMutex.Lock()
	round.Block = block
	round.State = RoundStateFinalizing
	round.ProposalTime = time.Now()
	round.ProcessingTime = time.Since(startTime)
	processingTime := round.ProcessingTime
	prm.roundMutex.Unlock()

	prepStart := round.StartTime
	if prepStart.IsZero() {
		prepStart = startTime
	}
	metrics.RoundPreparationDuration.Observe(time.Since(prepStart).Seconds())
	err := prm.bftClient.CertificationRequest(ctx, block)
	prm.noteCertifiedState(ctx, err)
	if err != nil {
		prm.logger.WithContext(ctx).Error("Failed to send certification request",
			"roundNumber", round.Number.String(),
			"error", err.Error())
		return fmt.Errorf("failed to send certification request: %w", err)
	}

	prm.logger.WithContext(ctx).Info("Certification request sent successfully",
		"roundNumber", round.Number.String())

	prm.roundMutex.Lock()
	prm.totalRounds++
	prm.roundMutex.Unlock()

	prm.logger.WithContext(ctx).Info("Parent round processed successfully",
		"roundNumber", round.Number.String(),
		"processingTime", processingTime.String(),
		"shardCount", len(round.ProcessedShardUpdates))

	return nil
}

// GetCurrentRound returns the current round (for BFT client callback compatibility)
func (prm *ParentRoundManager) GetCurrentRound() interface{} {
	prm.roundMutex.RLock()
	defer prm.roundMutex.RUnlock()
	return prm.currentRound
}

// GetSMT returns the parent SMT instance
func (prm *ParentRoundManager) GetSMT() *smt.ThreadSafeSMT {
	return prm.parentSMT
}

func (prm *ParentRoundManager) GetSMTBackend() smtbackend.Backend {
	return prm.smtBackend
}

func (prm *ParentRoundManager) CommittedRoot(ctx context.Context) ([]byte, *api.BigInt, error) {
	if prm.smtBackend == nil {
		return nil, nil, fmt.Errorf("SMT backend is not initialized")
	}
	state, err := prm.smtBackend.CommittedState(ctx)
	if err != nil {
		return nil, nil, err
	}
	return state.RootHash, state.BlockNumber, nil
}

// IsReady reports whether the parent round manager is ready to accept shard roots. It is not while its
// state is not the certified one, since it cannot certify them.
func (prm *ParentRoundManager) IsReady() bool {
	return prm.ready.Load() && !prm.behindCertified.Load()
}

// BehindCertifiedState reports whether the state of the parent is known not to be the certified one.
func (prm *ParentRoundManager) BehindCertifiedState() bool {
	return prm.behindCertified.Load()
}

// noteCertifiedState records whether a certification request was refused because the local state is not
// the certified one. That does not pass by itself: the shard updates behind the certified root are not
// in storage.
func (prm *ParentRoundManager) noteCertifiedState(ctx context.Context, requestErr error) {
	switch {
	case errors.Is(requestErr, bft.ErrCertifiedStateMismatch):
		prm.setBehindCertified(ctx, requestErr)
	case requestErr == nil:
		prm.behindCertified.Store(false)
	}
}

func (prm *ParentRoundManager) setBehindCertified(ctx context.Context, reason error) {
	if !prm.behindCertified.Swap(true) {
		prm.logger.WithContext(ctx).Error("Parent state is not the certified one, the parent is not ready",
			"error", reason.Error())
	}
}

// FinalizationReadLock is a no-op for parent mode (no SMT/block finalize race).
func (prm *ParentRoundManager) FinalizationReadLock() func() {
	return func() {}
}

// Parent aggregation keeps no status hints.
func (prm *ParentRoundManager) BeginRequestAdmission(api.StateID, uint64) (bool, func(uint64)) {
	return false, func(uint64) {}
}

// ProofStatus implements Manager: parent mode has no per-state pending knowledge.
func (prm *ParentRoundManager) ProofStatus(api.StateID) api.ProofStatus {
	return api.ProofStatusUnknown
}

func (prm *ParentRoundManager) GetKnownNotReadyBlock(stateID api.StateID) (*models.Block, bool) {
	return nil, false
}

func (prm *ParentRoundManager) GetProofReadyBlockByRoot(rootHash api.HexBytes) (*models.Block, bool) {
	return nil, false
}

func (prm *ParentRoundManager) GetCachedProofMetadata(stateID api.StateID, rootHash api.HexBytes) (*models.Block, *models.AggregatorRecord, bool) {
	return nil, nil, false
}

func (prm *ParentRoundManager) GetProofCacheStats() (pending int, records int, blocks int) {
	return 0, 0, 0
}

// Activate starts active round processing (called when node becomes leader in HA mode)
func (prm *ParentRoundManager) Activate(ctx context.Context) error {
	prm.logger.WithContext(ctx).Info("Activating parent round manager")
	prm.ready.Store(false)
	prm.behindCertified.Store(false)

	prm.roundMutex.RLock()
	alreadyActive := prm.activeCancel != nil
	prm.roundMutex.RUnlock()
	if alreadyActive {
		prm.logger.WithContext(ctx).Warn("Parent round manager already active, deactivating previous activation")
		if err := prm.Deactivate(ctx); err != nil {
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
		if err := prm.Deactivate(ctx); err != nil {
			prm.logger.WithContext(ctx).Error("Failed to deactivate after activation failure",
				"error", err.Error())
		}
	}()

	prm.roundMutex.Lock()
	prm.activeCtx = activeCtx
	prm.activeCancel = activeCancel
	prm.roundMutex.Unlock()

	// Reconstruct parent SMT from current shard states in storage
	// This ensures the follower-turned-leader has the latest state
	prm.logger.WithContext(ctx).Info("Reconstructing parent SMT from storage on leadership transition")
	if err := prm.reconstructParentSMT(ctx); err != nil {
		return fmt.Errorf("failed to reconstruct parent SMT on activation: %w", err)
	}

	// Get latest block number to determine starting round
	latestBlockNumber, err := prm.storage.BlockStorage().GetLatestNumber(ctx)
	if err != nil {
		return fmt.Errorf("failed to get latest block number: %w", err)
	}

	// Calculate next round number
	var nextRoundNumber *api.BigInt
	if latestBlockNumber == nil {
		nextRoundNumber = api.NewBigInt(nil)
		nextRoundNumber.SetInt64(1)
	} else {
		nextRoundNumber = api.NewBigInt(nil)
		nextRoundNumber.Set(latestBlockNumber.Int)
		nextRoundNumber.Add(nextRoundNumber.Int, big.NewInt(1))
	}

	// Only the real BFT client is started. The local stub would start its own
	// round and race the explicit round start below.
	if prm.config.BFT.Enabled {
		if err := prm.bftClient.Start(activeCtx); err != nil {
			return fmt.Errorf("failed to start BFT client: %w", err)
		}
		if err := prm.bftClient.WaitForInitialized(activeCtx); err != nil {
			return fmt.Errorf("failed to wait for BFT client initialization: %w", err)
		}
	}

	// The real BFT client has started the first round from the certificate that initialized it.
	// Without it, start the round here.
	if !prm.config.BFT.Enabled {
		// The stub certifies a proposal only while it handles the request, so a stored one is obsolete.
		left, found, err := prm.storedProposal(ctx, nextRoundNumber)
		if err != nil {
			return err
		}
		if found {
			if err := prm.AbandonDurableProposal(ctx, left); err != nil {
				return fmt.Errorf("failed to abandon parent proposal %s: %w", nextRoundNumber.String(), err)
			}
		}
		roundActiveCtx, round, err := prm.beginRound(ctx, nextRoundNumber, prm.lastReferenceTime())
		if err != nil {
			return fmt.Errorf("failed to start initial round: %w", err)
		}
		if round != nil {
			err := prm.runRound(roundActiveCtx, round)
			prm.roundWG.Done()
			if err != nil {
				return fmt.Errorf("failed to start initial round: %w", err)
			}
		}
	}

	prm.logger.WithContext(ctx).Info("Parent round manager activated successfully")

	prm.ready.Store(true)
	activated = true
	return nil
}

// Deactivate stops active round processing (called when node loses leadership in HA mode)
func (prm *ParentRoundManager) Deactivate(ctx context.Context) error {
	prm.logger.WithContext(ctx).Info("Deactivating parent round manager")
	prm.ready.Store(false)

	prm.roundMutex.Lock()
	activeCancel := prm.activeCancel
	prm.activeCancel = nil
	prm.activeCtx = nil
	prm.currentRound = nil
	prm.earlyUpdates = nil
	prm.roundMutex.Unlock()

	if activeCancel != nil {
		activeCancel()
	}
	// Stop BFT client
	prm.bftClient.Stop()
	prm.roundWG.Wait()

	prm.logger.WithContext(ctx).Info("Parent round manager deactivated successfully")
	return nil
}

// FinalizeBlockWithRetry attempts to finalize a block with retry logic.
// For parent mode, this is simpler than child mode since parent blocks are stored atomically.
func (prm *ParentRoundManager) FinalizeBlockWithRetry(ctx context.Context, block *models.Block) error {
	const maxRetries = 3
	const retryDelay = 1000 * time.Millisecond

	for attempt := 1; attempt <= maxRetries; attempt++ {
		err := prm.FinalizeBlock(ctx, block)
		if err == nil {
			return nil
		}

		prm.logger.Error("FinalizeBlock failed (parent mode)",
			"attempt", attempt,
			"maxAttempts", maxRetries,
			"blockNumber", block.Index.String(),
			"error", err.Error())

		// Retry after delay (unless last attempt)
		if attempt < maxRetries {
			prm.logger.Info("Retrying FinalizeBlock", "attempt", attempt)
			time.Sleep(retryDelay)
		}
	}
	return fmt.Errorf("FinalizeBlock failed after %d attempts (parent mode)", maxRetries)
}

// FinalizeBlock is called by BFT client when block is finalized
func (prm *ParentRoundManager) FinalizeBlock(ctx context.Context, block *models.Block) error {
	prm.logger.WithContext(ctx).Info("Finalizing parent block",
		"blockNumber", block.Index.String())

	finalizationStart := time.Now()

	prm.roundMutex.RLock()
	round := prm.currentRound
	var processedShardUpdates map[int]*models.ShardRootUpdate
	var snapshot *smt.ThreadSafeSmtSnapshot
	var proposalTime time.Time
	var processingTime time.Duration
	var roundStartTime time.Time
	if round != nil && round.ProcessedShardUpdates != nil {
		processedShardUpdates = make(map[int]*models.ShardRootUpdate)
		for shardKey, update := range round.ProcessedShardUpdates {
			processedShardUpdates[shardKey] = update
		}
		snapshot = round.Snapshot
		proposalTime = round.ProposalTime
		processingTime = round.ProcessingTime
		roundStartTime = round.StartTime
	}
	prm.roundMutex.RUnlock()

	if processedShardUpdates == nil || round.Number.Cmp(block.Index.Int) != 0 {
		// The round is gone, for example because the parent is being deactivated. Its shard updates are
		// in the stored proposal.
		recovered, err := prm.FinalizeCertifiedProposal(ctx, block.Index, block.RootHash, block.UnicityCertificate, block.PartitionView)
		if err != nil {
			return fmt.Errorf("failed to finalize parent block %s without its round: %w", block.Index.String(), err)
		}
		if !recovered {
			return fmt.Errorf("cannot finalize parent block %s without its round", block.Index.String())
		}
		return nil
	}

	if err := prm.storeFinalizedBlock(ctx, block, processedShardUpdates); err != nil {
		return err
	}

	if snapshot != nil {
		prm.logger.WithContext(ctx).Info("Committing parent SMT snapshot to main tree after successful block storage",
			"blockNumber", block.Index.String())

		prm.commitSnapshot(snapshot)
		prm.smtBackend.SetCommittedBlockNumber(block.Index)

		prm.logger.WithContext(ctx).Info("Successfully committed parent SMT snapshot to main tree",
			"blockNumber", block.Index.String())
	}
	if round != nil {
		prm.roundMutex.Lock()
		round.Finalized = true
		prm.roundMutex.Unlock()
	}

	finalizationTime := time.Since(finalizationStart)
	metrics.RoundFinalizationDuration.Observe(finalizationTime.Seconds())
	var bftWait time.Duration
	if !proposalTime.IsZero() {
		bftWait = finalizationStart.Sub(proposalTime)
	}
	totalRoundTime := processingTime + bftWait + finalizationTime
	shortDur := func(d time.Duration) string {
		if d <= 0 {
			return "0s"
		}
		return fmt.Sprintf("%.1fs", d.Seconds())
	}

	logFields := []interface{}{
		"block", block.Index.String(),
		"shards", len(processedShardUpdates),
		"roundTime", shortDur(totalRoundTime),
		"processing", shortDur(processingTime),
		"bftWait", shortDur(bftWait),
		"finalization", shortDur(finalizationTime),
	}
	prm.logger.WithContext(ctx).Info("Parent round completed", logFields...)

	prm.logger.WithContext(ctx).Info("Parent block finalized successfully",
		"blockNumber", block.Index.String())

	metrics.SetBlockHeight(block.Index.Int)
	if !roundStartTime.IsZero() {
		metrics.BlockCreationDuration.Observe(time.Since(roundStartTime).Seconds())
	}

	return nil
}

func (prm *ParentRoundManager) reconstructParentSMT(ctx context.Context) error {
	smtNodes, err := prm.storage.SmtStorage().GetAll(ctx)
	if err != nil {
		return fmt.Errorf("failed to get SMT nodes for reconstruction: %w", err)
	}

	// With no SMT nodes the tree stays empty, and the check below still runs. A parent that has
	// certified only empty rounds has blocks with the empty root, and the latest one is the committed
	// height. Shard states and their block are stored in one transaction, so no SMT nodes under a
	// latest block with another root is a storage fault.
	if len(smtNodes) == 0 {
		prm.logger.WithContext(ctx).Info("No SMT nodes found in storage, starting with an empty parent SMT")
	} else {
		prm.logger.WithContext(ctx).Info("Reconstructing parent SMT from current shard states",
			"nodeCount", len(smtNodes))
	}

	leaves := make([]*smt.Leaf, 0, len(smtNodes))
	for _, node := range smtNodes {
		path := new(big.Int).SetBytes(node.Key)

		leaf := smt.NewLeaf(path, node.Value)
		leaves = append(leaves, leaf)
	}

	if len(leaves) > 0 {
		prm.snapshotMutex.Lock()
		_, err := prm.parentSMT.AddLeaves(leaves)
		prm.snapshotMutex.Unlock()
		if err != nil {
			return fmt.Errorf("failed to add leaves to parent SMT during reconstruction: %w", err)
		}

		prm.logger.WithContext(ctx).Info("Successfully reconstructed parent SMT",
			"leafCount", len(leaves),
			"rootHash", api.HexBytes(prm.parentSMT.GetRootHashRaw()).String())
	}

	// Verify reconstructed root hash matches latest block (safety check).
	// Both sides are raw 32-byte roots (matching UC.IR.h / V2 wire format).
	latestBlock, err := prm.storage.BlockStorage().GetLatest(ctx)
	if err != nil {
		return fmt.Errorf("failed to get latest block for verification: %w", err)
	}
	if latestBlock != nil {
		reconstructedHash := api.HexBytes(prm.parentSMT.GetRootHashRaw())
		if !bytes.Equal(reconstructedHash, latestBlock.RootHash) {
			return fmt.Errorf("parent SMT reconstruction failed: root hash mismatch (got %s, expected %s)",
				reconstructedHash.String(), latestBlock.RootHash.String())
		}
		prm.logger.WithContext(ctx).Info("Parent SMT root hash verification passed",
			"rootHash", reconstructedHash.String(),
			"blockNumber", latestBlock.Index.String())
		prm.smtBackend.SetCommittedBlockNumber(latestBlock.Index)
	}

	return nil
}

func getShardIDs(shardUpdates map[int]*models.ShardRootUpdate) []int {
	shardIDs := make([]int, 0, len(shardUpdates))
	for shardKey := range shardUpdates {
		shardIDs = append(shardIDs, shardKey)
	}
	return shardIDs
}
