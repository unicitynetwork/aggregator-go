package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/unicitynetwork/bft-go-base/types"

	"github.com/unicitynetwork/aggregator-go/internal/bft/rest"
	"github.com/unicitynetwork/aggregator-go/internal/commitmentcount"
	"github.com/unicitynetwork/aggregator-go/internal/config"
	"github.com/unicitynetwork/aggregator-go/internal/events"
	"github.com/unicitynetwork/aggregator-go/internal/gateway"
	"github.com/unicitynetwork/aggregator-go/internal/ha"
	"github.com/unicitynetwork/aggregator-go/internal/ha/state"
	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/longpoll"
	"github.com/unicitynetwork/aggregator-go/internal/metrics"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/proofpub"
	"github.com/unicitynetwork/aggregator-go/internal/round"
	"github.com/unicitynetwork/aggregator-go/internal/service"
	"github.com/unicitynetwork/aggregator-go/internal/smt"
	"github.com/unicitynetwork/aggregator-go/internal/storage"
	"github.com/unicitynetwork/aggregator-go/internal/storage/interfaces"
	"github.com/unicitynetwork/aggregator-go/internal/storage/mongodb"
	"github.com/unicitynetwork/aggregator-go/internal/trustbase"
	"github.com/unicitynetwork/aggregator-go/internal/trustbase/utb"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// gracefulExit flushes async logger and exits with the given code
func gracefulExit(asyncLogger *logger.AsyncLoggerWrapper, code int) {
	if asyncLogger != nil {
		asyncLogger.Stop()
	}
	os.Exit(code)
}

func main() {
	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		fmt.Printf("Failed to load configuration: %v\n", err)
		os.Exit(1)
	}

	// Initialize logger
	baseLogger, err := logger.NewWithConfig(logger.LogConfig{
		Level:           cfg.Logging.Level,
		Format:          cfg.Logging.Format,
		Output:          cfg.Logging.Output,
		EnableJSON:      cfg.Logging.EnableJSON,
		FilePath:        cfg.Logging.FilePath,
		MaxSizeMB:       cfg.Logging.MaxSizeMB,
		MaxBackups:      cfg.Logging.MaxBackups,
		MaxAgeDays:      cfg.Logging.MaxAgeDays,
		CompressBackups: cfg.Logging.CompressBackups,
	})
	if err != nil {
		fmt.Printf("Failed to initialize logger: %v\n", err)
		os.Exit(1)
	}

	// Wrap with async logger if enabled
	var log *logger.Logger
	var asyncLogger *logger.AsyncLoggerWrapper
	if cfg.Logging.EnableAsync {
		bufferSize := cfg.Logging.AsyncBufferSize
		if bufferSize <= 0 {
			bufferSize = 10000 // Default buffer size
		}
		asyncLogger = logger.NewAsyncLogger(baseLogger, bufferSize)
		log = asyncLogger.Logger
		log.WithComponent("main").Info("Async logging enabled",
			"bufferSize", bufferSize)
	} else {
		log = baseLogger
	}

	// Log file logging configuration if enabled
	if cfg.Logging.FilePath != "" {
		log.WithComponent("main").Info("File logging enabled",
			"filePath", cfg.Logging.FilePath,
			"maxSizeMB", cfg.Logging.MaxSizeMB,
			"maxBackups", cfg.Logging.MaxBackups,
			"maxAgeDays", cfg.Logging.MaxAgeDays,
			"compress", cfg.Logging.CompressBackups)
	}

	log.WithComponent("main").Info("Starting Unicity Aggregator")

	// create global context
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	commitmentQueue, storageInstance, err := storage.NewStorage(ctx, cfg, log)
	if err != nil {
		log.WithComponent("main").Error("Failed to initialize storage", "error", err.Error())
		gracefulExit(asyncLogger, 1)
	}

	if cfg.Storage.UseRedisForCommitments {
		log.WithComponent("main").Info("Using Redis for commitment queue and MongoDB for persistence",
			"redis_host", cfg.Redis.Host,
			"redis_port", cfg.Redis.Port,
			"flush_interval", cfg.Storage.RedisFlushInterval,
			"max_batch_size", cfg.Storage.RedisMaxBatchSize)
	} else {
		log.WithComponent("main").Info("Using MongoDB for all storage")
	}

	connectionTestCtx, connectionTestCancelFn := context.WithTimeout(ctx, 10*time.Second)
	if err := storageInstance.Ping(connectionTestCtx); err != nil {
		connectionTestCancelFn()
		log.WithComponent("main").Error("Failed to connect to database", "error", err.Error())
		gracefulExit(asyncLogger, 1)
	}
	connectionTestCancelFn()

	log.WithComponent("main").Info("Database connection established")

	// Store trust bases from config files
	trustBaseStore := storageInstance.TrustBaseStorage()
	trustBaseValidator := trustbase.NewTrustBaseValidator(trustBaseStore)
	for _, tb := range cfg.BFT.TrustBases {
		if err := trustBaseValidator.Verify(ctx, &tb); err != nil {
			log.WithComponent("main").Error("Trust base verification failed", "error", err.Error())
			gracefulExit(asyncLogger, 1)
		}
		if err := trustBaseStore.Store(ctx, &tb); err != nil {
			if errors.Is(err, interfaces.ErrTrustBaseAlreadyExists) {
				log.WithComponent("main").Warn("Trust base already exists, not overwriting it", "epoch", tb.GetEpoch())
			} else {
				log.WithComponent("main").Error("Failed to store trust base", "epoch", tb.GetEpoch(), "error", err.Error())
				gracefulExit(asyncLogger, 1)
			}
		} else {
			log.WithComponent("main").Info("Stored trust base", "epoch", tb.GetEpoch())
		}
	}

	if err := commitmentQueue.Initialize(ctx); err != nil {
		log.WithComponent("main").Error("Failed to initialize commitment queue", "error", err.Error())
		gracefulExit(asyncLogger, 1)
	}

	// Create the shared state tracker for block sync height
	stateTracker := state.NewSyncStateTracker()

	eventBus := events.NewEventBus(log)
	startFatalErrorListener(ctx, log, eventBus, stop)

	// Load last committed unicity certificate (can be nil for genesis).
	// NOTE: this is the aggregator's own trusted storage and is NOT re-authenticated here;
	// certificates delivered by the network (including retained redeliveries) are
	// authenticated at the BFT client intake boundary. Do not treat restored or legacy
	// database contents as newly authenticated material.
	var luc *types.UnicityCertificate
	lastBlock, err := storageInstance.BlockStorage().GetLatest(ctx)
	if err != nil {
		log.WithComponent("main").Error("Failed to load last stored block", "error", err.Error())
		gracefulExit(asyncLogger, 1)
	}
	if lastBlock != nil {
		if err := types.Cbor.Unmarshal(lastBlock.UnicityCertificate, &luc); err != nil {
			log.WithComponent("main").Error("Failed to decode unicity certificate", "error", err.Error())
			gracefulExit(asyncLogger, 1)
		}
	}

	// Create SMT instance based on sharding mode
	var smtInstance *smt.SparseMerkleTree
	switch cfg.Sharding.Mode {
	case config.ShardingModeStandalone, config.ShardingModeBFTShard:
		smtInstance = smt.NewSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits)
	case config.ShardingModeChild:
		smtInstance = smt.NewChildSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits, cfg.Sharding.Child.ShardID)
	case config.ShardingModeParent:
		smtInstance = smt.NewParentSparseMerkleTree(api.SHA256, cfg.Sharding.ShardIDLength)
	default:
		log.WithComponent("main").Error("Unsupported sharding mode", "mode", cfg.Sharding.Mode)
		gracefulExit(asyncLogger, 1)
	}
	threadSafeSmt := smt.NewThreadSafeSMT(smtInstance)

	// Create trust base manager if BFT is enabled, otherwise use trust base store as the provider
	var trustBaseProvider interfaces.TrustBaseProvider
	if cfg.BFT.Enabled {
		bftRestClient := rest.NewBFTRestClient(cfg.BFT.RPCAddress)
		trustBaseProvider = trustbase.NewTrustBaseManager(log, trustBaseStore, bftRestClient, trustBaseValidator)
	} else {
		trustBaseProvider = trustBaseStore
	}

	// Create round manager based on sharding mode
	roundManager, err := round.NewManager(ctx, cfg, log, commitmentQueue, storageInstance, stateTracker, luc, eventBus, threadSafeSmt, trustBaseProvider)
	if err != nil {
		log.WithComponent("main").Error("Failed to create round manager", "error", err.Error())
		gracefulExit(asyncLogger, 1)
	}

	// Optional long-poll on inclusion-proof reads: the registry is woken by the publication,
	// expiry and role-change sources and bounds the waits by LONG_POLL_MAX_WAITERS.
	waitRegistry := longpoll.New(longpoll.Config{MaxWaiters: cfg.Server.LongPollMaxWaiters, Concurrency: cfg.Server.ConcurrencyLimit})
	longPoll := &longpoll.Coordinator{Reg: waitRegistry, MaxWait: cfg.Server.LongPollMaxWait, Budget: config.LongPollMethodBudget}
	metrics.SetLongPollGaugeSource(func() metrics.LongPollGauges {
		st := waitRegistry.Stats()
		return metrics.LongPollGauges{Reserved: st.Reserved, Queued: st.Queued, Running: st.Running}
	})

	// The leader selector is set below when HA is enabled.
	var ls leaderSelector

	// The shard's commitment count since genesis: advanced by an indexer that steps only on the
	// leader (always without HA), woken after each finalization, and read by get_block_height.
	var countIndexer *commitmentcount.Indexer
	var countStore *mongodb.CommitmentCountStorage
	if commitmentcount.Enabled(cfg) {
		if s, ok := storageInstance.(interface {
			CommitmentCountStorage() *mongodb.CommitmentCountStorage
		}); ok {
			countStore = s.CommitmentCountStorage()
			// Reads ls on every step: it is assigned after this closure is built.
			active := func(ctx context.Context) bool {
				if ls == nil {
					return true
				}
				leader, err := ls.IsLeader(ctx)
				return err == nil && leader
			}
			countIndexer = commitmentcount.NewIndexer(countStore, storageInstance.BlockStorage().GetLatestNumber, commitmentcount.Options{
				PageSize:      10_000,
				SweepInterval: 5 * time.Second,
				PageYield:     50 * time.Millisecond,
				Active:        active,
			}, log)
		} else {
			log.WithComponent("main").Error("Commitment count needs MongoDB storage; continuing without it")
		}
	}

	if n, ok := roundManager.(interface{ SetWaitNotifier(func()) }); ok {
		if countIndexer != nil {
			n.SetWaitNotifier(func() {
				waitRegistry.Notify()
				countIndexer.Nudge()
			})
		} else {
			n.SetWaitNotifier(waitRegistry.Notify)
		}
	}

	// Initialize round manager (SMT restoration, etc.)
	if err := roundManager.Start(ctx); err != nil {
		log.WithComponent("main").Error("Failed to start round manager", "error", err.Error())
		gracefulExit(asyncLogger, 1)
	}

	// Initialize leader selector and block syncer if enabled
	var bs blockSyncer
	if cfg.HA.Enabled {
		log.WithComponent("main").Info("High availability mode enabled")
		ls = ha.NewLeaderElection(log, cfg.HA, storageInstance.LeadershipStorage(), eventBus)
		ls.Start(ctx)

		// Disable block syncing for parent aggregator mode
		// Parent mode uses state-based SMT (current shard roots) rather than history-based (commitment leaves)
		if cfg.Sharding.Mode == config.ShardingModeParent {
			log.WithComponent("main").Info("Block syncing disabled for parent aggregator mode - SMT will be reconstructed on leadership transition")
		} else {
			log.WithComponent("main").Info("Starting block syncer")
			syncer := ha.NewBlockSyncer(log, ls, storageInstance, roundManager.GetSMTBackend(), cfg.Sharding.Child.ShardID, cfg.HA.BlockSyncInterval, stateTracker)
			if pv, ok := roundManager.(interface{ ProofViewPublisher() *proofpub.Publisher }); ok && pv.ProofViewPublisher() != nil {
				// followers retain the state they replay so they can serve it after promotion
				syncer.SetViewPublisher(pv.ProofViewPublisher())
			}
			syncer.SetNotify(waitRegistry.Notify)
			bs = syncer
			bs.Start(ctx)
		}

		// In HA mode, listen for leadership changes to activate/deactivate the round manager
		go func() {
			if err := startLeaderChangedEventListener(ctx, log, cfg, roundManager, bs, ls, eventBus, waitRegistry); err != nil {
				log.WithComponent("ha-listener").Error("Fatal error on leader changed event listener", "error", err.Error())
			}
		}()
	} else {
		log.WithComponent("main").Info("High availability mode is disabled, running as standalone leader")
		// In non-HA mode, activate the round manager directly
		if err := roundManager.Activate(ctx); err != nil {
			log.WithComponent("main").Error("Failed to activate round manager", "error", err.Error())
			gracefulExit(asyncLogger, 1)
		}
	}

	if countIndexer != nil {
		go countIndexer.Run(ctx)
	}

	aggregatorService, err := service.NewService(ctx, cfg, log, roundManager, commitmentQueue, storageInstance, ls)
	if err != nil {
		log.WithComponent("main").Error("Failed to create service", "error", err.Error())
		gracefulExit(asyncLogger, 1)
	}
	if countStore != nil {
		if s, ok := aggregatorService.(interface {
			SetCommitmentCountReader(service.CommitmentCountReader)
		}); ok {
			s.SetCommitmentCountReader(countStore)
		}
	}

	// Initialize gateway server
	server := gateway.NewServer(cfg, log, aggregatorService)
	server.SetLongPoll(longPoll)

	// The signed trust-base history (record version 2), when configured. An invalid configuration, or one that disagrees with the trust base the
	// aggregator itself holds, stops the start; it never falls back to the version 1 trust bases.
	if cfg.UTB.Enabled() {
		guard, err := loadTrustBaseHistory(ctx, cfg, aggregatorService, storageInstance)
		if err != nil {
			log.WithComponent("main").Error("Trust-base history refused", "error", err.Error())
			gracefulExit(asyncLogger, 1)
		}
		server.SetTrustBaseHistory(guard)
		go refreshTrustBaseHistory(ctx, log, guard.History())
		epoch, id := guard.History().Tip()
		log.WithComponent("main").Info("Serving the trust-base history", "network", guard.History().Network(), "genesisEpoch", guard.History().GenesisEpoch(),
			"tipEpoch", epoch, "tipEntryId", fmt.Sprintf("0x%x", id))
	}

	// get_inclusion_proofs.v1: served from the retained-view catalog, or explicitly
	// unsupported (unsupported_configuration) when this deployment cannot serve it.
	batchHandler, unsupportedReason := service.NewBatchProofHandlerWithLongPoll(cfg, roundManager, storageInstance, aggregatorService, longPoll)
	server.SetBatchProofHandler(batchHandler)
	if unsupportedReason != "" {
		log.WithComponent("main").Info("get_inclusion_proofs.v1 unsupported in this deployment", "reason", unsupportedReason)
	}

	// get_non_inclusion_proof.v1: absence at the latest certified snapshot, same retained views.
	niHandler, niReason := service.NewNonInclusionHandler(cfg, roundManager, aggregatorService)
	server.SetNonInclusionHandler(niHandler)
	if niReason != "" {
		log.WithComponent("main").Info("get_non_inclusion_proof.v1 unsupported in this deployment", "reason", niReason)
	}

	// Start server in a goroutine
	go func() {
		if err := server.Start(); err != nil {
			log.WithComponent("main").Error("Server failed to start", "error", err.Error())
		}
	}()

	log.WithComponent("main").Info("Aggregator started successfully",
		"host", cfg.Server.Host,
		"port", cfg.Server.Port)

	// Wait for interrupt signal
	<-ctx.Done()

	log.WithComponent("main").Info("Shutting down gracefully...")

	// Create shutdown context with timeout
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	// Stop server: it drains the handlers (h2c included) and the workers of long-poll requests
	// while storage is open. It gets a share of the shutdown time; the rest remains for the later
	// steps. If work is still running afterwards, storage must not be closed beneath it.
	serverCtx, serverCancel := context.WithTimeout(shutdownCtx, 20*time.Second)
	err = server.Stop(serverCtx)
	serverCancel()
	if errors.Is(err, gateway.ErrShutdownIncomplete) {
		log.WithComponent("main").Error("Handlers still running after the shutdown deadline; not closing storage", "error", err.Error())
		if asyncLogger != nil {
			asyncLogger.Stop()
		}
		os.Exit(1)
	}
	if err != nil {
		log.WithComponent("main").Error("Failed to stop server gracefully", "error", err.Error())
	}

	// Stop block syncer if it was started
	if bs != nil {
		bs.Stop()
	}

	// Stop leader selector if it was started
	if ls != nil {
		ls.Stop(shutdownCtx)
	}

	// Stop round manager
	if err := roundManager.Stop(shutdownCtx); err != nil {
		log.WithComponent("main").Error("Failed to stop round manager gracefully", "error", err.Error())
	}

	// Close storage backends
	if err := commitmentQueue.Close(shutdownCtx); err != nil {
		log.WithComponent("main").Error("Failed to close commitment queue gracefully", "error", err.Error())
	}
	if err := storageInstance.Close(shutdownCtx); err != nil {
		log.WithComponent("main").Error("Failed to close storage gracefully", "error", err.Error())
	}

	log.WithComponent("main").Info("Aggregator shut down successfully")

	// Stop async logger if enabled
	if asyncLogger != nil {
		asyncLogger.Stop()
	}

	// Close file logger if enabled
	if err := baseLogger.Close(); err != nil {
		fmt.Printf("Failed to close file logger: %v\n", err)
	}
}

func startFatalErrorListener(ctx context.Context, log *logger.Logger, eventBus *events.EventBus, stop context.CancelFunc) {
	fatalCh := eventBus.Subscribe(events.TopicFatalError)
	go func() {
		defer func() {
			if err := eventBus.Unsubscribe(events.TopicFatalError, fatalCh); err != nil {
				log.WithComponent("fatal-listener").Error("Failed to unsubscribe from fatal error topic", "error", err)
			}
		}()
		for {
			select {
			case <-ctx.Done():
				return
			case evt := <-fatalCh:
				source := "unknown"
				detail := ""
				switch e := evt.(type) {
				case events.FatalErrorEvent:
					source = e.Source
					detail = e.Error
				case *events.FatalErrorEvent:
					source = e.Source
					detail = e.Error
				}
				log.WithComponent("fatal-listener").Error("Fatal error event received, shutting down",
					"source", source,
					"error", detail)
				stop()
				return
			}
		}
	}()
}

// waitDrainer ends the long-poll waits of this node around a local role transition.
type waitDrainer interface {
	Drain(permanent bool)
	Reopen()
}

func startLeaderChangedEventListener(ctx context.Context, log *logger.Logger, cfg *config.Config, roundManager round.Manager, bs blockSyncer, leader leaderSelector, eventBus *events.EventBus, waits waitDrainer) error {
	log.WithComponent("ha-listener").Info("Subscribing to TopicLeaderChanged")
	leaderChangedCh := eventBus.Subscribe(events.TopicLeaderChanged)
	defer func() {
		if err := eventBus.Unsubscribe(events.TopicLeaderChanged, leaderChangedCh); err != nil {
			log.WithComponent("ha-listener").Error("Failed to unsubscribe from TopicLeaderChanged", "error", err)
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return nil
		case e := <-leaderChangedCh:
			// Waits are drained on either role transition and admitted again once it settles
			// (Activate/Deactivate returned, or the transition failed); the waiters observe the
			// resulting local state.
			if waits != nil {
				waits.Drain(false)
			}
			func() {
				if waits != nil {
					defer waits.Reopen()
				}
				evt := e.(*events.LeaderChangedEvent)
				log.WithComponent("ha-listener").Info("Received LeaderChangedEvent", "isLeader", evt.IsLeader)
				if evt.IsLeader {
					// In child and standalone mode, we must sync SMT state before starting to produce blocks
					// In parent mode, the Activate call handles SMT reconstruction, no block sync needed.
					if cfg.Sharding.Mode != config.ShardingModeParent {
						if bs == nil {
							log.WithComponent("ha-listener").Error("Cannot activate leader without block syncer")
							resignLeadership(ctx, log, leader)
							return
						}
						if err := syncBeforeActivation(ctx, log, bs, leader, eventBus); err != nil {
							log.WithComponent("ha-listener").Error("failed to sync to latest block on leadership change", "error", err)
							if errors.Is(err, ha.ErrDiskSMTDiverged) {
								resignLeadership(ctx, log, leader)
								publishFatalPromotionError(eventBus, err)
								return
							}
							if ctx.Err() == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, errLeadershipLost) {
								resignLeadership(ctx, log, leader)
							}
							return
						}
					}
					isStillLeader, err := leader.VerifyLeadership(ctx)
					if err != nil {
						log.WithComponent("ha-listener").Error("Failed to verify leadership before activation", "error", err)
						resignLeadership(ctx, log, leader)
						return
					}
					if !isStillLeader {
						log.WithComponent("ha-listener").Warn("Leadership was lost before activation")
						return
					}
					if err := roundManager.Activate(ctx); err != nil {
						log.WithComponent("ha-listener").Error("Failed to activate round manager", "error", err)
						resignLeadership(ctx, log, leader)
					}
				} else {
					if err := roundManager.Deactivate(ctx); err != nil {
						log.WithComponent("ha-listener").Error("Failed to deactivate round manager", "error", err)
					}
				}

			}()
		}
	}
}

var errLeadershipLost = errors.New("leadership lost")

func syncBeforeActivation(ctx context.Context, log *logger.Logger, bs blockSyncer, leader leaderSelector, eventBus *events.EventBus) error {
	syncCtx, cancel := leadershipLossContext(ctx, log, eventBus)
	defer cancel()

	isStillLeader, err := leader.VerifyLeadership(syncCtx)
	if err != nil {
		return fmt.Errorf("failed to verify leadership before sync: %w", err)
	}
	if !isStillLeader {
		return errLeadershipLost
	}

	log.WithComponent("ha-listener").Info("Becoming leader, syncing to latest finalized block...")
	target, err := bs.SyncToLatestFinalizedBlock(syncCtx)
	if err != nil {
		return err
	}
	if err := syncCtx.Err(); err != nil {
		return err
	}
	if target == nil {
		log.WithComponent("ha-listener").Info("Sync complete, no finalized blocks found")
		return nil
	}
	log.WithComponent("ha-listener").Info("Sync complete",
		"targetBlock", target.Index.String(),
		"targetRoot", target.RootHash.String())
	return nil
}

func leadershipLossContext(ctx context.Context, log *logger.Logger, eventBus *events.EventBus) (context.Context, context.CancelFunc) {
	syncCtx, cancel := context.WithCancel(ctx)
	leaderChangedCh := eventBus.Subscribe(events.TopicLeaderChanged)
	go func() {
		defer func() {
			if err := eventBus.Unsubscribe(events.TopicLeaderChanged, leaderChangedCh); err != nil {
				log.WithComponent("ha-listener").Error("Failed to unsubscribe from promotion leadership watcher", "error", err)
			}
		}()
		for {
			select {
			case <-syncCtx.Done():
				return
			case e := <-leaderChangedCh:
				evt, ok := e.(*events.LeaderChangedEvent)
				if ok && !evt.IsLeader {
					cancel()
					return
				}
			}
		}
	}()
	return syncCtx, cancel
}

func resignLeadership(ctx context.Context, log *logger.Logger, leader leaderSelector) {
	resignCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := leader.Resign(resignCtx); err != nil {
		log.WithComponent("ha-listener").Error("Failed to resign leadership", "error", err)
	}
}

func publishFatalPromotionError(eventBus *events.EventBus, err error) {
	eventBus.Publish(events.TopicFatalError, events.FatalErrorEvent{
		Source: "ha-promotion",
		Error:  err.Error(),
	})
}

type blockSyncer interface {
	Start(ctx context.Context)
	Stop()
	SyncToLatestFinalizedBlock(ctx context.Context) (*models.Block, error)
}

type leaderSelector interface {
	IsLeader(ctx context.Context) (bool, error)
	VerifyLeadership(ctx context.Context) (bool, error)
	Resign(ctx context.Context) error
	Start(ctx context.Context)
	Stop(ctx context.Context)
}

// The Mongo storage offers the durable trust-base history store; renaming the method would otherwise turn every V2 start into a refusal.
var _ interface{ TrustBaseHistoryStore() utb.Store } = (*mongodb.Storage)(nil)

// trustBaseHistoryRefreshInterval is how often replicas sharing a database adopt the entries another one has persisted.
const trustBaseHistoryRefreshInterval = 10 * time.Second

// loadTrustBaseHistory opens the configured bundle together with the durable store, and checks the held history against the trust base the aggregator
// already holds. The storage must offer a durable store: the history never runs memory-only, so a restart cannot fall back to a shorter one. An active
// epoch the history does not cover yet is not an error (the aggregator starts, degraded, until an append covers it); a contradiction is.
func loadTrustBaseHistory(ctx context.Context, cfg *config.Config, svc service.TrustBaseService, storage interface{}) (*utb.Guard, error) {
	pin, err := cfg.UTB.Pin()
	if err != nil {
		return nil, err
	}
	network, err := cfg.UTBNetwork()
	if err != nil {
		return nil, err
	}
	provider, ok := storage.(interface{ TrustBaseHistoryStore() utb.Store })
	if !ok {
		return nil, errors.New("the configured storage cannot persist the trust-base history; refusing to serve it from memory")
	}
	history, err := utb.Open(ctx, utb.LoadConfig{Path: cfg.UTB.BundleFile, Pin: pin, Network: network}, provider.TrustBaseHistoryStore())
	if err != nil {
		return nil, err
	}
	guard := utb.NewGuard(history, svc.GetLatestTrustBase)
	if err := guard.CheckInstalled(ctx, svc.GetTrustBases); err != nil {
		return nil, err
	}
	return guard, nil
}

// refreshTrustBaseHistory copies entries already persisted by another process sharing the database. It is not a source of new entries.
func refreshTrustBaseHistory(ctx context.Context, log *logger.Logger, h *utb.History) {
	t := time.NewTicker(trustBaseHistoryRefreshInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if n, err := h.Refresh(ctx); err != nil {
				log.WithComponent("main").Error("Trust-base history refresh failed", "error", err.Error())
			} else if n > 0 {
				epoch, _ := h.Tip()
				log.WithComponent("main").Info("Trust-base history extended from the shared store", "adopted", n, "tipEpoch", epoch)
			}
		}
	}
}
