package bft

import (
	"bytes"
	"context"
	"crypto"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/unicitynetwork/aggregator-go/internal/proofmaterial"
	"math/big"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/unicitynetwork/bft-core/network"
	"github.com/unicitynetwork/bft-core/network/protocol/certification"
	"github.com/unicitynetwork/bft-core/network/protocol/handshake"
	cryptobft "github.com/unicitynetwork/bft-go-base/crypto"
	"github.com/unicitynetwork/bft-go-base/types"

	"github.com/unicitynetwork/aggregator-go/internal/config"
	"github.com/unicitynetwork/aggregator-go/internal/events"
	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/metrics"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

const (
	idle status = iota
	initializing
	normal
	stopping
)

var (
	ErrStaleCertificationRound = errors.New("stale certification round")
	ErrCertifiedRootMismatch   = errors.New("certified root does not match proposed block root")
	ErrInvalidUCSequence       = errors.New("invalid unicity certificate sequence")
	ErrCertifiedStateMismatch  = errors.New("local committed state does not match latest certified root")
	ErrBFTClientStopping       = errors.New("BFT client is stopping")
	ErrBFTFinalizationFailed   = errors.New("BFT processing stopped after fatal finalization failure")
)

// BFTClientImpl handles communication with the BFT root chain via P2P network
type (
	BFTClientImpl struct {
		conf        *config.BFTConfig
		status      atomic.Value
		partitionID types.PartitionID
		shardID     types.ShardID
		logger      *logger.Logger
		eventBus    *events.EventBus

		// Protects peer, network, and signer.
		mu      sync.Mutex
		peer    *network.Peer
		network *BftNetwork
		signer  cryptobft.Signer

		// Latest UC this node has seen. Can be ahead of the committed UC during recovery.
		luc                    atomic.Pointer[types.UnicityCertificate]
		roundManager           RoundManager
		proposedBlock          *models.Block
		resumedDurableProposal bool
		// Track the next round number expected by root chain
		nextExpectedRound atomic.Uint64
		// Track the next epoch expected by root chain technical record
		nextExpectedEpoch atomic.Uint64
		// Track the root round number to detect repeat UCs
		lastRootRound atomic.Uint64
		// Mutex to ensure sequential UC processing
		ucProcessingMutex sync.Mutex
		// Latched before reporting a fatal error to the asynchronous shutdown listener.
		finalizationFailed atomic.Bool

		msgLoopCancelFn context.CancelFunc
		msgLoopDone     chan struct{}
		stopDone        chan struct{}

		// timestamp when last UC was received
		lastCertResponseTime atomic.Int64
		// timestamp when last certification request was sent (unix nano)
		certRequestTime atomic.Int64
		// sentRequest is the last signed certification request; guarded by ucProcessingMutex.
		sentRequest *sentRequest
		// deliver and now replace the network and the clock of the resends in tests.
		deliver func(ctx context.Context, req *certification.BlockCertificationRequest, luc *types.UnicityCertificate) error
		now     func() time.Time

		trustBaseStore TrustBaseStore

		// Trust base history for the certification intake (local reads only on the message path),
		// the admitted root peer set, and the single background catch-up worker.
		// last inactivity recovery attempt (unix milli), to pace handshakes while the root is stalled
		lastRecovery atomic.Int64
		intakeOnce   sync.Once
		history      IntakeTrustBases
		members      *Membership
		catchup      *catchUp
		// highest root round of an authenticated, sequence-checked UC; only an advance refreshes
		// lastCertResponseTime
		lastAuthRootRound atomic.Uint64
		// admitted trust base head as last seen, to decide whether an epoch is merely unknown
		admittedHead atomic.Uint64

		// Optional proof material (partition view sidecar) intake. Staged views are
		// keyed by complete UC digest and published only once that exact UC is accepted.
		proofStaging  *proofmaterial.Staging
		proofSink     atomic.Pointer[proofmaterial.Sink]
		proofTopology proofmaterial.TopologyProvider
		// lastResponseRound is the newest shard input record round seen in a certification response.
		lastResponseRound atomic.Uint64
		// authn is the boundary which authenticates received certificates
		authn         *ucAuthenticator
		publishedMu   sync.Mutex
		published     map[proofmaterial.Digest]bool // recent accepted UC digests -> partition view delivered to the sink
		publishedFIFO []proofmaterial.Digest
		// nextShardConfHash is the hash of the configured next shard configuration (nil: none).
		// nextShardConfSeen is set by the first authenticated certificate under it, which is logged once.
		nextShardConfHash []byte
		nextShardConfSeen atomic.Bool
	}

	BFTClient interface {
		Start(ctx context.Context) error
		Stop()
		WaitForInitialized(ctx context.Context) error
		CertificationRequest(ctx context.Context, block *models.Block) error
	}

	RoundManager interface {
		FinalizeBlock(ctx context.Context, block *models.Block) error
		FinalizeBlockWithRetry(ctx context.Context, block *models.Block) error
		// StartNewRound and StartNextRoundFromPrecollector take the reference
		// time the new round must pin: the seal timestamp of the certificate
		// that ended the previous round. The round builds every leaf value from
		// it and reports it as the input record timestamp, so it cannot be
		// re-read later without risking disagreement with leaves already
		// inserted.
		StartNewRound(ctx context.Context, roundNumber *api.BigInt, referenceTime uint64) error
		StartNextRoundFromPrecollector(ctx context.Context, roundNumber *api.BigInt, referenceTime uint64) error
		CommittedRoot(ctx context.Context) ([]byte, *api.BigInt, error)
	}

	DurableProposalFinalizer interface {
		FinalizeCertifiedProposal(ctx context.Context, blockNumber *api.BigInt, rootHash api.HexBytes, unicityCertificate, partitionView api.HexBytes) (bool, error)
	}

	DurableProposalLoader interface {
		LoadDurableProposal(ctx context.Context, blockNumber *api.BigInt) (*models.Block, bool, error)
	}

	DurableProposalValidator interface {
		ValidateDurableProposal(ctx context.Context, block *models.Block, baseRoot []byte) (bool, error)
	}

	// EmptyRoundFinalizer is implemented by a round manager whose FinalizeCertifiedProposal needs only
	// the certificate to finalize a round with an unchanged root, and no stored proposal.
	EmptyRoundFinalizer interface {
		FinalizesEmptyRoundsFromCertificate() bool
	}

	// FinalizedRoundChecker reports whether storage holds the block for a round as finalized with the given root.
	FinalizedRoundChecker interface {
		IsFinalizedWithRoot(ctx context.Context, blockNumber *api.BigInt, rootHash api.HexBytes) (bool, error)
	}

	DurableProposalAbandoner interface {
		AbandonDurableProposal(ctx context.Context, block *models.Block) error
	}

	TrustBaseStore interface {
		GetByEpoch(ctx context.Context, epoch uint64) (*types.RootTrustBaseV1, error)
	}

	status int
)

func NewBFTClient(
	ctx context.Context,
	conf *config.BFTConfig,
	roundManager RoundManager,
	trustBaseStore TrustBaseStore,
	luc *types.UnicityCertificate,
	logger *logger.Logger,
	eventBus *events.EventBus,
) (*BFTClientImpl, error) {
	logger.Info("Creating BFT Client")
	bftClient := &BFTClientImpl{
		logger:         logger,
		partitionID:    conf.ShardConf.PartitionID,
		shardID:        conf.ShardConf.ShardID,
		roundManager:   roundManager,
		trustBaseStore: trustBaseStore,
		conf:           conf,
		eventBus:       eventBus,
		authn:          newUCAuthenticator(conf.ShardConf.NetworkID, trustBaseStore),
		proofStaging:   proofmaterial.NewStaging(proofmaterial.DefaultStagingEntries),
		published:      map[proofmaterial.Digest]bool{},
	}
	confHashes, err := shardConfHashes(conf)
	if err != nil {
		return nil, err
	}
	bftClient.authn.withShardConfHashes(confHashes...)
	if len(confHashes) > 1 {
		bftClient.nextShardConfHash = confHashes[1]
		logger.Info("Accepting certificates of the current and the next shard configuration",
			"epoch", conf.ShardConf.Epoch, "hash", hex.EncodeToString(confHashes[0]),
			"nextEpoch", conf.NextShardConf.Epoch, "nextEpochStart", conf.NextShardConf.EpochStart,
			"nextHash", hex.EncodeToString(confHashes[1]))
	}
	topo, err := proofTopologyFromConfig(conf)
	if err != nil {
		return nil, fmt.Errorf("invalid consolidation topology: %w", err)
	}
	bftClient.proofTopology = topo
	bftClient.status.Store(idle)
	bftClient.luc.Store(luc)
	bftClient.lastCertResponseTime.Store(time.Now().UnixMilli())
	bftClient.lastAuthRootRound.Store(luc.GetRootRoundNumber())
	bftClient.ensureIntake()
	return bftClient, nil
}

func (c *BFTClientImpl) PartitionID() types.PartitionID {
	return c.partitionID
}

func (c *BFTClientImpl) ShardID() types.ShardID {
	return c.shardID
}

func (c *BFTClientImpl) Peer() *network.Peer {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peer
}

// ensureIntake wires (once) the trust base history, the peer membership and the catch-up worker.
func (c *BFTClientImpl) ensureIntake() {
	c.intakeOnce.Do(c.initIntake)
}

func (c *BFTClientImpl) initIntake() {
	liveEpoch := c.luc.Load().GetRootEpoch()
	if h, ok := c.trustBaseStore.(IntakeTrustBases); ok {
		c.history = h
	} else {
		c.history = localHistory{c.trustBaseStore}
	}
	c.members = newMembership(c.history, liveEpoch)
	c.catchup = newCatchUp(c.history, c.logger)
	c.catchup.onRun = func(ctx context.Context) {
		// retry a failed publication whatever the head and the live epoch are
		if c.members.Dirty() {
			c.refreshMembership(ctx)
		}
	}
	c.catchup.onAdmitted = func(ctx context.Context, epoch uint64) {
		for cur := c.admittedHead.Load(); epoch > cur && !c.admittedHead.CompareAndSwap(cur, epoch); cur = c.admittedHead.Load() {
		}
		c.refreshMembership(ctx)
	}
	c.catchup.onHead = func(ctx context.Context, head uint64) bool {
		// the head moved without this worker (for example another HA node admitted an epoch)
		for {
			cur := c.admittedHead.Load()
			if head <= cur {
				return false
			}
			if c.admittedHead.CompareAndSwap(cur, head) {
				break
			}
		}
		c.refreshMembership(ctx)
		return true
	}
	c.catchup.onCaughtUp = func(ctx context.Context) {
		// the responses that triggered the catch-up were dropped; ask the root again through the
		// existing handshake path
		c.mu.Lock()
		n, id := c.network, ""
		if c.peer != nil {
			id = c.peer.ID().String()
		}
		c.mu.Unlock()
		if n == nil {
			return
		}
		if err := c.sendHandshake(ctx, n, id); err != nil {
			c.logger.WithContext(ctx).Warn("handshake after catch-up failed", "error", err.Error())
		}
	}
}

// refreshMembership republishes the admitted root peers. A failure keeps the previous set, leaves
// the membership dirty and schedules a retry by the catch-up worker, so a transient local error can
// not strand newly admitted roots.
func (c *BFTClientImpl) refreshMembership(ctx context.Context) {
	if err := c.members.Refresh(ctx); err != nil {
		c.logger.WithContext(ctx).Warn("failed to refresh the admitted root peers, will retry", "error", err.Error())
		c.catchup.RetryLater(time.Second)
	}
}

func (c *BFTClientImpl) IsValidator() bool {
	return true
}

func (c *BFTClientImpl) Start(ctx context.Context) error {
	c.logger.WithContext(ctx).Info("Starting BFT Client")
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.finalizationFailed.Load() {
		return ErrBFTFinalizationFailed
	}
	clientStatus := c.status.Load().(status)
	if clientStatus == stopping {
		return ErrBFTClientStopping
	}
	if clientStatus != idle {
		c.logger.WithContext(ctx).Warn("BFT Client is not idle, skipping start")
		return nil
	}
	c.ensureIntake()
	c.status.Store(initializing)
	started := false
	var self *network.Peer
	defer func() {
		if started {
			return
		}
		if self != nil {
			if err := self.Close(); err != nil {
				c.logger.WithContext(ctx).Error("Failed to close partially initialized peer", "error", err)
			}
		}
		c.peer = nil
		c.network = nil
		c.signer = nil
		c.status.Store(idle)
	}()

	peerConf, err := c.conf.PeerConf()
	if err != nil {
		return fmt.Errorf("failed to create peer configuration: %w", err)
	}
	self, err = network.NewPeer(ctx, peerConf, c.logger.Logger, nil)
	if err != nil {
		return err
	}
	signer, err := c.conf.KeyConf.Signer()
	if err != nil {
		return fmt.Errorf("failed to create signer: %w", err)
	}

	// Only admitted root peers may send certification responses. Fail closed: without a membership
	// the network is not started.
	if err := c.members.Refresh(ctx); err != nil {
		return fmt.Errorf("failed to determine the admitted root peers: %w", err)
	}
	if head, err := c.history.Head(ctx); err == nil {
		c.admittedHead.Store(head)
	}
	opts := DefaultNetworkOptions
	opts.AdmitPeer = c.members.Admit
	opts.RevalidatePeer = c.members.Contains
	networkP2P, err := NewLibP2PNetwork(ctx, self, c.logger, opts)
	if err != nil {
		return fmt.Errorf("failed to create libp2p network: %w", err)
	}

	if err := self.BootstrapConnect(ctx, c.logger.Logger); err != nil {
		return fmt.Errorf("failed to bootstrap peer: %w", err)
	}

	c.peer = self
	c.network = networkP2P
	c.signer = signer

	msgLoopCtx, cancelFn := context.WithCancel(ctx)
	c.msgLoopCancelFn = cancelFn
	msgLoopDone := make(chan struct{})
	c.msgLoopDone = msgLoopDone
	nodeID := self.ID().String()
	// startup recovery: extend the admitted history even if no traffic is admitted (a complete
	// root key replacement while this node was down must not deadlock behind the peer filter)
	c.catchup.Signal()
	go c.catchup.Run(msgLoopCtx)
	go func() {
		defer close(msgLoopDone)
		c.logger.WithContext(ctx).Info("BFT client event loop started")
		if err := c.loop(msgLoopCtx, networkP2P, nodeID); err != nil {
			c.logger.Error("BFT event loop thread exited with error", "error", err.Error())
		} else {
			c.logger.Info("BFT event loop thread finished")
		}
	}()
	started = true

	return nil
}

func (c *BFTClientImpl) Stop() {
	c.logger.Info("Stopping BFT Client")
	c.mu.Lock()

	clientStatus := c.status.Load().(status)
	if clientStatus == idle {
		c.mu.Unlock()
		c.logger.Warn("BFT Client is already idle, skipping stop")
		return
	}
	if clientStatus == stopping {
		stopDone := c.stopDone
		c.mu.Unlock()
		if stopDone != nil {
			<-stopDone
		}
		return
	}

	c.status.Store(stopping)
	stopDone := make(chan struct{})
	c.stopDone = stopDone
	if c.msgLoopCancelFn != nil {
		c.msgLoopCancelFn()
		c.msgLoopCancelFn = nil
	}
	c.mu.Unlock()

	// Cancel first so in-flight UC processing can unblock before Stop waits for it.
	c.ucProcessingMutex.Lock()
	c.mu.Lock()
	if c.peer != nil {
		if err := c.peer.Close(); err != nil {
			c.logger.Error("Failed to close peer host", "error", err)
		}
		c.peer = nil
		c.network = nil
		c.signer = nil
	}

	// Proposal state belongs to this BFT session. The durable proposal in
	// storage is the recovery source after a restart or HA reactivation.
	c.proposedBlock = nil
	c.resumedDurableProposal = false
	c.certRequestTime.Store(0)

	msgLoopDone := c.msgLoopDone
	c.msgLoopDone = nil
	c.mu.Unlock()
	c.ucProcessingMutex.Unlock()

	if msgLoopDone != nil {
		<-msgLoopDone
	}

	c.mu.Lock()
	c.status.Store(idle)
	c.stopDone = nil
	close(stopDone)
	c.mu.Unlock()
}

func (c *BFTClientImpl) sendHandshake(ctx context.Context, bftNetwork *BftNetwork, nodeID string) error {
	metrics.BFTHandshakesTotal.WithLabelValues(c.shardID.String()).Inc()
	c.logger.WithContext(ctx).Debug("sending handshake to root chain")
	if bftNetwork == nil {
		return errors.New("BFT network is not initialized")
	}

	// load trust base: the newest admitted epoch, so that after a catch-up the new roots are asked
	c.ensureIntake()
	rootEpoch := c.luc.Load().GetRootEpoch()
	if head := c.admittedHead.Load(); head > rootEpoch {
		rootEpoch = head
	}
	tb, err := c.authn.trustBase(ctx, rootEpoch)
	if err != nil {
		return err
	}
	// select some random root nodes
	rootIDs, err := randomNodeSelector(tb, defaultHandshakeNodes)
	if err != nil {
		return fmt.Errorf("failed to select root nodes for handshake: %w", err)
	}
	// A newly admitted epoch may not be active yet: also ask some roots of the live epoch.
	if liveEpoch := c.luc.Load().GetRootEpoch(); liveEpoch != rootEpoch {
		if liveTB, lerr := c.authn.trustBase(ctx, liveEpoch); lerr == nil {
			if liveIDs, serr := randomNodeSelector(liveTB, defaultHandshakeNodes); serr == nil {
				rootIDs = mergePeerIDs(rootIDs, liveIDs)
			}
		}
	}
	if err = bftNetwork.Send(ctx,
		handshake.Handshake{
			PartitionID: c.PartitionID(),
			ShardID:     c.ShardID(),
			NodeID:      nodeID,
		},
		rootIDs...); err != nil {
		return fmt.Errorf("failed to send handshake: %w", err)
	}
	return nil
}

func (c *BFTClientImpl) loop(ctx context.Context, bftNetwork *BftNetwork, nodeID string) error {
	if bftNetwork == nil {
		return errors.New("BFT network is not initialized")
	}
	received := bftNetwork.ReceivedChannel()

	if err := c.sendHandshake(ctx, bftNetwork, nodeID); err != nil {
		return fmt.Errorf("failed to send initial handshake: %w", err)
	}

	heartbeat := time.NewTicker(c.conf.HeartbeatInterval)
	defer heartbeat.Stop()

	for !c.finalizationFailed.Load() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case m, ok := <-received:
			if !ok {
				return errors.New("network received channel is closed")
			}
			c.logger.WithContext(ctx).Debug("received message", "type", fmt.Sprintf("%T", m))
			c.handleMessage(ctx, m)
		case <-heartbeat.C:
			if c.recoveryDue(time.Now()) {
				c.logger.Warn("BFT client inactivity timeout exceeded, sending new handshake")
				c.catchup.Signal()
				if err := c.sendHandshake(ctx, bftNetwork, nodeID); err != nil {
					c.logger.Error("failed to send handshake on inactivity timeout", "error", err.Error())
				}
			}
		}
	}
	return ErrBFTFinalizationFailed
}

// recoveryDue reports whether an inactivity recovery (handshake and catch-up wake) should run now:
// no authenticated advancing UC for InactivityTimeout, and the previous recovery attempt at least
// InactivityTimeout ago. A handshake reply that does not advance the root round does not refresh the
// timer, so without pacing a stalled root chain would see a handshake and a REST probe every
// heartbeat instead of one per InactivityTimeout.
func (c *BFTClientImpl) recoveryDue(now time.Time) bool {
	timeout := c.conf.InactivityTimeout
	if now.Sub(time.UnixMilli(c.lastCertResponseTime.Load())) <= timeout {
		return false
	}
	if last := c.lastRecovery.Load(); last != 0 && now.Sub(time.UnixMilli(last)) < timeout {
		return false
	}
	c.lastRecovery.Store(now.UnixMilli())
	return true
}

func (c *BFTClientImpl) handleMessage(ctx context.Context, msg any) {
	switch mt := msg.(type) {
	case *certification.CertificationResponse:
		c.logger.WithContext(ctx).Info("received CertificationResponse")
		if err := c.handleCertificationResponse(ctx, mt); err != nil {
			c.logResponseError(ctx, "CertificationResponse", err)
		}
	case *certification.CertificationResponseV2:
		c.logger.WithContext(ctx).Info("received CertificationResponseV2")
		// The envelope is already structurally valid (version, framing). The ordinary
		// response goes through the unchanged handler; the opaque view is optional.
		if err := c.handleCertificationResponse(ctx, mt.Legacy()); err != nil {
			c.logResponseError(ctx, "CertificationResponseV2", err)
		}
	default:
		c.logger.WithContext(ctx).Info("received unknown message")
	}
}

// logResponseError reports a response that could not be processed. A stale certificate is routine:
// it is counted and logged at DEBUG. Anything else is logged as an error.
func (c *BFTClientImpl) logResponseError(ctx context.Context, kind string, err error) {
	if errors.Is(err, ErrStaleUC) {
		metrics.BFTStaleUCTotal.WithLabelValues(c.shardID.String()).Inc()
		c.logger.WithContext(ctx).Debug("ignoring a stale unicity certificate (a root that lags)", "message", kind, "reason", err.Error())
		return
	}
	c.logger.WithContext(ctx).Error("error processing "+kind+" message", "error", err.Error())
}

func (c *BFTClientImpl) handleCertificationResponse(ctx context.Context, cr *certification.CertificationResponse) error {
	c.ensureIntake()
	// raw reception is counted, but it is not liveness and not progress: only an authenticated,
	// sequence-checked UC with an advancing root round refreshes the recovery timer (noteAuthenticated)
	metrics.BFTCertificationResponsesTotal.WithLabelValues(c.shardID.String()).Inc()

	// malformed nested shapes (null path elements) are rejected before anything evaluates them
	if err := validateUCShape(&cr.UC); err != nil {
		return fmt.Errorf("invalid CertificationResponse: malformed unicity certificate: %w", err)
	}
	if err := cr.IsValid(); err != nil {
		return fmt.Errorf("invalid CertificationResponse: %w", err)
	}
	if cr.Partition != c.PartitionID() || !cr.Shard.Equal(c.ShardID()) {
		return fmt.Errorf("got CertificationResponse for a wrong shard %s - %s", cr.Partition, cr.Shard)
	}
	if epoch, head := cr.UC.GetRootEpoch(), c.admittedHead.Load(); head > 0 && epoch > head {
		// beyond the admitted history: no store read, no REST; only wake the worker (coalesced).
		// "Not admitted yet" is not "invalid": nothing is accepted, nothing is cached as invalid.
		c.catchup.Signal()
		return fmt.Errorf("%w: epoch %d", ErrEpochNotAdmitted, epoch)
	}

	// verify UC: configured network, exact root epoch, epoch start and quorum; the partition
	// view of the same response is authenticated within the same operation (one resolution of
	// the authority and history, one judgment of the shared seal)
	op := c.authn.beginIntake(ctx)
	if err := op.verifyUC(&cr.UC, c.partitionID, c.shardID); err != nil {
		if errors.Is(err, ErrEpochNotAdmitted) {
			c.catchup.Signal()
		}
		return fmt.Errorf("failed to verify UC: %w", err)
	}

	c.logger.WithContext(ctx).Info(fmt.Sprintf("handleCertificationResponse: UC round %d, next round %d, next leader %s",
		cr.UC.GetRoundNumber(), cr.Technical.Round, cr.Technical.Leader))

	// Only the response's own UC is processed; the view's other leaves are never dispatched.
	c.stagePartitionViewOp(ctx, op, cr)

	if err := c.handleUnicityCertificate(ctx, &cr.UC, &cr.Technical); err != nil {
		return err
	}
	c.publishSidecarFill(ctx, &cr.UC)
	return nil
}

// ErrStaleUC marks an authentic certificate the client has already moved past. A root node that
// lags behind answers with one. It is refused like any other out-of-sequence certificate (the error
// also wraps ErrInvalidUCSequence), but it is routine, so it is not logged as a fault.
var ErrStaleUC = errors.New("stale unicity certificate")

// isStaleUC reports whether uc, already authenticated, is a certificate the client has moved past:
// an older partition round certified at an older root round, or the held partition round with the
// same input record re-issued at an earlier root round. A root node that lags behind sends these.
// It matches the stale class of bft-core's shardnode.ClassifyUC, which the bft-core version used
// here does not have. Every other ordering, and a different input record for the held partition
// round, is not stale and is left to types.CheckNonEquivocatingCertificates.
func isStaleUC(prev, uc *types.UnicityCertificate) bool {
	if prev == nil || uc == nil || prev.InputRecord == nil || uc.InputRecord == nil {
		return false
	}
	if uc.GetRootRoundNumber() >= prev.GetRootRoundNumber() {
		return false
	}
	switch round, prevRound := uc.GetRoundNumber(), prev.GetRoundNumber(); {
	case round < prevRound:
		return true
	case round == prevRound:
		ir, err := uc.InputRecord.Bytes()
		if err != nil {
			return false
		}
		prevIR, err := prev.InputRecord.Bytes()
		if err != nil {
			return false
		}
		return bytes.Equal(ir, prevIR)
	default:
		return false
	}
}

func (c *BFTClientImpl) handleUnicityCertificate(ctx context.Context, uc *types.UnicityCertificate, tr *certification.TechnicalRecord) error {
	// Ensure sequential processing of UCs to prevent race conditions
	c.ucProcessingMutex.Lock()
	defer c.ucProcessingMutex.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}

	if c.finalizationFailed.Load() {
		return ErrBFTFinalizationFailed
	}

	c.logger.WithContext(ctx).Debug("Acquired UC processing lock",
		"ucRound", uc.GetRoundNumber(),
		"rootRound", uc.GetRootRoundNumber())

	prevLUC := c.luc.Load()
	wasInitializing := c.status.Load() == initializing
	previousRootRound := c.lastRootRound.Load()
	previousExpectedRound := c.nextExpectedRound.Load()
	previousExpectedEpoch := c.nextExpectedEpoch.Load()
	restoreUCState := func() {
		c.luc.Store(prevLUC)
		c.lastRootRound.Store(previousRootRound)
		c.nextExpectedRound.Store(previousExpectedRound)
		c.nextExpectedEpoch.Store(previousExpectedEpoch)
	}
	rollbackInitialization := func() {
		if wasInitializing {
			restoreUCState()
		}
	}
	completeInitialization := func() {
		if wasInitializing {
			c.status.CompareAndSwap(initializing, normal)
		}
	}
	// A repeat can be the first certificate after restart. Its successor may
	// already be stored under this seal, just as for an ordinary first UC.
	startInitialRound := func() error {
		next := api.NewBigIntFromUint64(tr.Round)
		resumed, err := c.resumeDurableProposalLocked(ctx, next)
		if err != nil {
			c.proposedBlock = nil
			c.resumedDurableProposal = false
			c.certRequestTime.Store(0)
			rollbackInitialization()
			return err
		}
		if !resumed {
			if err := c.roundManager.StartNewRound(ctx, next, referenceTimeFromUC(uc)); err != nil {
				c.logger.WithContext(ctx).Error("Failed to start first round after initialization",
					"nextRoundNumber", next.String(), "error", err.Error())
				rollbackInitialization()
				return err
			}
		}
		completeInitialization()
		return nil
	}

	if prevLUC != nil {
		// A certificate already moved past is refused before anything below runs, so no state,
		// pending request or liveness timestamp changes. Impossible orderings and equivocation
		// are not stale and still fail the check that follows.
		if isStaleUC(prevLUC, uc) {
			return fmt.Errorf("%w: %w: partition round %d at root round %d, held partition round %d at root round %d", ErrStaleUC, ErrInvalidUCSequence,
				uc.GetRoundNumber(), uc.GetRootRoundNumber(), prevLUC.GetRoundNumber(), prevLUC.GetRootRoundNumber())
		}
		if err := types.CheckNonEquivocatingCertificates(prevLUC, uc); err != nil {
			return fmt.Errorf("%w: %w", ErrInvalidUCSequence, err)
		}
	}
	// as we can be connected to several root nodes, we can receive the same UC multiple times
	if uc.IsDuplicate(prevLUC) {
		if !wasInitializing {
			c.logger.WithContext(ctx).Debug(fmt.Sprintf("duplicate UC (same root round %d)", uc.GetRootRoundNumber()))
			c.resendRequestLocked(ctx, prevLUC, tr)
			return nil
		}
		c.logger.WithContext(ctx).Info("Using retained UC to complete BFT client initialization",
			"partitionRound", uc.GetRoundNumber(),
			"rootRound", uc.GetRootRoundNumber())
	}

	isRepeat, err := uc.IsRepeat(prevLUC)
	if err != nil {
		return fmt.Errorf("failed to check repeat UC: %w", err)
	}
	c.noteAuthenticated(ctx, uc)
	if isRepeat {
		c.logger.WithContext(ctx).Warn("Received repeat UC - root chain timed out waiting for certification",
			"partitionRound", uc.GetRoundNumber(),
			"prevRootRound", prevLUC.GetRootRoundNumber(),
			"newRootRound", uc.GetRootRoundNumber())

		recovered, err := c.reconcileRepeatedUC(ctx, uc)
		if err != nil {
			return err
		}

		if err := c.abandonProposedBlockLocked(ctx, "repeat UC"); err != nil {
			return err
		}

		// Store the repeat UC and update root round tracking after durable
		// cleanup succeeds, so a failed cleanup can be retried by the next UC.
		c.luc.Store(uc)
		c.lastRootRound.Store(uc.GetRootRoundNumber())
		if recovered {
			c.publishProofMaterial(ctx, uc, proofmaterial.KindFinalized, uc.GetRoundNumber(), true)
		} else {
			c.publishProofMaterial(ctx, uc, proofmaterial.KindRepeat, 0, false)
		}

		c.nextExpectedRound.Store(tr.Round)
		c.nextExpectedEpoch.Store(tr.Epoch)
		if wasInitializing {
			return startInitialRound()
		}

		nextRoundNumber := api.NewBigIntFromUint64(tr.Round)
		c.logger.WithContext(ctx).Info("Starting new round after repeat UC",
			"nextRoundNumber", nextRoundNumber.String())
		if err := c.roundManager.StartNewRound(ctx, nextRoundNumber, referenceTimeFromUC(uc)); err != nil {
			restoreUCState()
			return err
		}
		return nil
	}

	// Log both partition and root rounds for better tracking
	c.logger.WithContext(ctx).Info("Handling new unicity certificate",
		"partitionRound", uc.GetRoundNumber(),
		"rootRound", uc.GetRootRoundNumber(),
		"prevPartitionRound", func() uint64 {
			if prevLUC != nil {
				return prevLUC.GetRoundNumber()
			}
			return 0
		}(),
		"prevRootRound", c.lastRootRound.Load())

	c.luc.Store(uc)
	c.lastRootRound.Store(uc.GetRootRoundNumber())

	nextRoundNumber := big.NewInt(0)
	nextRoundNumber.SetUint64(tr.Round)

	// Store the next expected round number
	c.nextExpectedRound.Store(tr.Round)
	c.nextExpectedEpoch.Store(tr.Epoch)

	if wasInitializing {
		c.logger.WithContext(ctx).Info("BFT client initialization finished",
			"nextRoundNumber", nextRoundNumber.String())
		if len(uc.InputRecord.Hash) == 0 {
			// the genesis/empty certified state: a node without committed blocks serves
			// non-inclusion at it (the sink refuses it for any node with history)
			c.publishProofMaterial(ctx, uc, proofmaterial.KindInitial, 0, false)
		}

		recovered, err := c.finalizeCertifiedDurableProposalLocked(ctx, uc)
		if err != nil {
			rollbackInitialization()
			return err
		}
		if recovered {
			c.publishProofMaterial(ctx, uc, proofmaterial.KindFinalized, uc.GetRoundNumber(), true)
			c.logger.WithContext(ctx).Info("Durable proposal finalized from initialization UC",
				"ucRound", uc.GetRoundNumber(),
				"nextRoundNumber", nextRoundNumber.String())
		}
		return startInitialRound()
	}

	// Check if we have a proposed block that matches the UC round
	blockNum := "nil"
	expectedRound := uc.GetRoundNumber()
	if c.proposedBlock != nil {
		blockNum = c.proposedBlock.Index.String()
		proposedRound := c.proposedBlock.Index.Uint64()

		// If the UC is for a different round than our proposed block, we need to handle it
		if proposedRound != expectedRound {
			c.logger.WithContext(ctx).Warn("UC round does not match proposed block round",
				"ucRound", expectedRound,
				"proposedBlockRound", proposedRound,
				"nextRound", tr.Round)

			// If root chain has moved ahead, we need to skip to catch up
			if expectedRound < proposedRound {
				c.logger.WithContext(ctx).Warn("Root chain is behind our proposed round - likely timing issue",
					"ucRound", expectedRound,
					"ourProposedRound", proposedRound,
					"nextRoundRequired", tr.Round)
				if err := c.abandonProposedBlockLocked(ctx, "round mismatch"); err != nil {
					return err
				}

				// Start new round immediately with root chain's next round
				c.logger.WithContext(ctx).Info("Starting new round to sync with root chain",
					"nextRoundNumber", nextRoundNumber.String())
				err := c.roundManager.StartNewRound(ctx, api.NewBigInt(nextRoundNumber), referenceTimeFromUC(uc))
				if err != nil {
					c.logger.WithContext(ctx).Error("Failed to start new round for sync",
						"nextRoundNumber", nextRoundNumber.String(),
						"error", err.Error())
				}
				return err
			}

			c.logger.WithContext(ctx).Warn("UC is newer than proposed block, abandoning stale proposal",
				"ucRound", expectedRound,
				"proposedBlockRound", proposedRound,
				"nextRound", tr.Round)
			if err := c.abandonProposedBlockLocked(ctx, "newer UC"); err != nil {
				return err
			}
			blockNum = "nil"
		}
	}

	// Check if we have a proposed block to finalize
	if c.proposedBlock == nil {
		if uc != nil && uc.InputRecord != nil {
			ucCbor, err := types.Cbor.Marshal(uc)
			if err != nil {
				c.logger.WithContext(ctx).Error("Failed to encode unicity certificate",
					"error", err.Error())
				return fmt.Errorf("failed to encode unicity certificate: %w", err)
			}
			if finalizer, ok := c.roundManager.(DurableProposalFinalizer); ok {
				recovered, err := finalizer.FinalizeCertifiedProposal(ctx,
					api.NewBigInt(new(big.Int).SetUint64(expectedRound)),
					api.HexBytes(append([]byte(nil), uc.InputRecord.Hash...)),
					api.NewHexBytes(ucCbor), c.stagedPartitionView(ucCbor),
				)
				if err != nil {
					c.logger.WithContext(ctx).Error("Failed to finalize durable proposal",
						"ucRound", expectedRound,
						"error", err.Error())
					metrics.BFTErrorsTotal.Inc()
					c.publishFatalError(ctx, err)
					return fmt.Errorf("failed to finalize durable proposal: %w", err)
				}
				if recovered {
					c.publishProofMaterial(ctx, uc, proofmaterial.KindFinalized, expectedRound, true)
					c.logger.WithContext(ctx).Info("Durable proposal finalized from UC",
						"ucRound", expectedRound,
						"nextRoundNumber", nextRoundNumber.String())
					err := c.roundManager.StartNewRound(ctx, api.NewBigInt(nextRoundNumber), referenceTimeFromUC(uc))
					if err != nil {
						c.logger.WithContext(ctx).Error("Failed to start next round after durable proposal recovery",
							"nextRoundNumber", nextRoundNumber.String(),
							"error", err.Error())
					}
					return err
				}
			}
		}
		c.logger.WithContext(ctx).Warn("No proposed block to finalize, starting next round",
			"ucRound", expectedRound,
			"nextRoundNumber", nextRoundNumber.String())
		// This can happen if:
		// 1. We just started and haven't proposed a block yet
		// 2. We cleared the proposed block due to sync issues
		// 3. The root chain advanced without us sending a certification request

		// Start the next round directly
		err := c.roundManager.StartNewRound(ctx, api.NewBigInt(nextRoundNumber), referenceTimeFromUC(uc))
		if err != nil {
			c.logger.WithContext(ctx).Error("Failed to start next round",
				"nextRoundNumber", nextRoundNumber.String(),
				"error", err.Error())
		}
		return err
	}

	if uc == nil || uc.InputRecord == nil {
		return fmt.Errorf("cannot finalize block %s: UC input record is missing", c.proposedBlock.Index.String())
	}
	if !bytes.Equal(uc.InputRecord.Hash, c.proposedBlock.RootHash) {
		err := fmt.Errorf("%w: block %s root %s, UC root %s",
			ErrCertifiedRootMismatch,
			c.proposedBlock.Index.String(),
			c.proposedBlock.RootHash.String(),
			api.HexBytes(uc.InputRecord.Hash).String())
		c.logger.WithContext(ctx).Error("UC root does not match proposed block root",
			"blockNumber", c.proposedBlock.Index.String(),
			"blockRoot", c.proposedBlock.RootHash.String(),
			"ucRoot", api.HexBytes(uc.InputRecord.Hash).String())
		if abandonErr := c.abandonProposedBlockLocked(ctx, "certified root mismatch"); abandonErr != nil {
			c.logger.WithContext(ctx).Error("Failed to abandon proposed block after certified root mismatch",
				"error", abandonErr.Error())
		}
		metrics.BFTErrorsTotal.Inc()
		c.publishFatalError(ctx, err)
		return err
	}

	c.logger.WithContext(ctx).Info("Finalizing block with unicity certificate",
		"blockNumber", blockNum,
		"ucRound", expectedRound)

	if certStart := c.certRequestTime.Swap(0); certStart > 0 {
		metrics.BFTCertificationDuration.Observe(float64(time.Now().UnixNano()-certStart) / 1e9)
	}

	ucCbor, err := types.Cbor.Marshal(uc)
	if err != nil {
		c.logger.WithContext(ctx).Error("Failed to encode unicity certificate",
			"error", err.Error())
		rollbackInitialization()
		return fmt.Errorf("failed to encode unicity certificate: %w", err)
	}
	c.proposedBlock.UnicityCertificate = api.NewHexBytes(ucCbor)
	c.proposedBlock.PartitionView = c.stagedPartitionView(ucCbor)

	if c.resumedDurableProposal {
		finalizer, ok := c.roundManager.(DurableProposalFinalizer)
		if !ok {
			rollbackInitialization()
			return errors.New("round manager does not support durable proposal finalization")
		}
		recovered, err := finalizer.FinalizeCertifiedProposal(ctx,
			api.NewBigInt(new(big.Int).Set(c.proposedBlock.Index.Int)),
			api.HexBytes(append([]byte(nil), uc.InputRecord.Hash...)),
			api.NewHexBytes(ucCbor), c.proposedBlock.PartitionView,
		)
		if err != nil {
			c.logger.WithContext(ctx).Error("Failed to finalize resumed durable proposal",
				"blockNumber", c.proposedBlock.Index.String(),
				"error", err.Error())
			metrics.BFTErrorsTotal.Inc()
			c.publishFatalError(ctx, err)
			rollbackInitialization()
			return fmt.Errorf("failed to finalize resumed durable proposal: %w", err)
		}
		if !recovered {
			rollbackInitialization()
			return fmt.Errorf("resumed durable proposal %s was not finalized", c.proposedBlock.Index.String())
		}
		c.publishProofMaterial(ctx, uc, proofmaterial.KindFinalized, c.proposedBlock.Index.Uint64(), true)
		c.proposedBlock = nil
		c.resumedDurableProposal = false

		c.logger.WithContext(ctx).Info("Resumed durable proposal finalized, starting new round",
			"nextRoundNumber", nextRoundNumber.String())
		err = c.roundManager.StartNewRound(ctx, api.NewBigInt(nextRoundNumber), referenceTimeFromUC(uc))
		if err != nil {
			c.logger.WithContext(ctx).Error("Failed to start new round",
				"nextRoundNumber", nextRoundNumber.String(),
				"error", err.Error())
			rollbackInitialization()
			return err
		}
		completeInitialization()
		return nil
	}

	if err := c.roundManager.FinalizeBlockWithRetry(ctx, c.proposedBlock); err != nil {
		c.logger.WithContext(ctx).Error("Failed to finalize block after retries",
			"blockNumber", c.proposedBlock.Index.String(),
			"error", err.Error())
		metrics.BFTErrorsTotal.Inc()
		c.publishFatalError(ctx, err)
		return fmt.Errorf("failed to finalize block after retries: %w", err)
	}

	c.publishProofMaterial(ctx, uc, proofmaterial.KindFinalized, c.proposedBlock.Index.Uint64(), true)

	// Clear the proposed block after finalization
	c.proposedBlock = nil
	c.resumedDurableProposal = false

	c.logger.WithContext(ctx).Info("Block finalized, starting new round",
		"nextRoundNumber", nextRoundNumber.String())

	err = c.roundManager.StartNextRoundFromPrecollector(ctx, api.NewBigInt(nextRoundNumber), referenceTimeFromUC(uc))
	if err != nil {
		c.logger.WithContext(ctx).Error("Failed to start new round",
			"nextRoundNumber", nextRoundNumber.String(),
			"error", err.Error())
	}
	return err
}

// shardConfHashes are the hashes of the configured shard configuration and of the optional next one
// (BFT_NEXT_SHARD_CONF_FILE). The certificates of this shard must commit to one of them. The next one
// covers a configuration change: its certificates are accepted from the switch on, with no restart at
// that moment.
func shardConfHashes(conf *config.BFTConfig) ([][]byte, error) {
	current, err := conf.ShardConf.Hash(crypto.SHA256)
	if err != nil {
		return nil, fmt.Errorf("hashing the shard configuration: %w", err)
	}
	hashes := [][]byte{current}
	if conf.NextShardConf != nil {
		next, err := conf.NextShardConf.Hash(crypto.SHA256)
		if err != nil {
			return nil, fmt.Errorf("hashing the next shard configuration: %w", err)
		}
		hashes = append(hashes, next)
	}
	return hashes, nil
}

// proofTopologyFromConfig derives the OPTIONAL independently pinned topology used to
// validate partition views more strictly (BFT_CONSOLIDATION_TOPOLOGY_FILE). Without it
// views are authenticated by the seal alone: the scheme and every configuration hash are
// the ones the root quorum signed. Returns nil when no pins are configured.
func proofTopologyFromConfig(conf *config.BFTConfig) (proofmaterial.TopologyProvider, error) {
	if conf == nil || conf.ShardConf == nil || len(conf.ConsolidationShards) == 0 {
		return nil, nil
	}
	scheme := make(types.ShardingScheme, 0, len(conf.ConsolidationShards))
	hashes := make(map[string][]byte, len(conf.ConsolidationShards))
	for _, sh := range conf.ConsolidationShards {
		h, err := hex.DecodeString(strings.TrimPrefix(sh.ConfigHash, "0x"))
		if err != nil {
			return nil, fmt.Errorf("shard %q configuration hash: %w", sh.ShardID, err)
		}
		if _, dup := hashes[sh.ShardID.Key()]; dup {
			return nil, fmt.Errorf("duplicate shard %q", sh.ShardID)
		}
		scheme = append(scheme, sh.ShardID)
		hashes[sh.ShardID.Key()] = h
	}
	if len(scheme) == 1 && scheme[0].Length() == 0 {
		scheme = types.ShardingScheme{}
	}
	t, err := proofmaterial.NewStaticTopology(scheme, hashes)
	if err != nil {
		return nil, err
	}
	return t, nil
}

// noteResponseRound counts responses which certify no new shard block: the shard input
// record round must advance beyond the newest one already received for the response to
// carry new work (new finalized block). Re-deliveries, timeout repeats and extra traffic
// with an advancing root round all count as non-progress. Only authenticated, sequence-checked
// certificates are counted (noteAuthenticated).
func (c *BFTClientImpl) noteResponseRound(uc *types.UnicityCertificate) {
	if uc == nil || uc.InputRecord == nil {
		return
	}
	round := uc.InputRecord.RoundNumber
	for {
		last := c.lastResponseRound.Load()
		if round > last {
			if c.lastResponseRound.CompareAndSwap(last, round) {
				return
			}
			continue
		}
		metrics.BFTCertificationResponseNonProgressTotal.WithLabelValues(c.shardID.String()).Inc()
		return
	}
}

// noteAuthenticated records that an authenticated, sequence-checked UC arrived. Only an advance of the
// authenticated root round refreshes the recovery timer, so an old valid UC replayed by a peer can not
// suppress recovery; legitimate timeout/repeat UCs advance the root round even when the shard round
// does not. A newer live epoch republishes the admitted peer set.
func (c *BFTClientImpl) noteAuthenticated(ctx context.Context, uc *types.UnicityCertificate) {
	c.ensureIntake()
	c.noteResponseRound(uc)
	r := uc.GetRootRoundNumber()
	for {
		cur := c.lastAuthRootRound.Load()
		if r <= cur {
			break
		}
		if c.lastAuthRootRound.CompareAndSwap(cur, r) {
			c.lastCertResponseTime.Store(time.Now().UnixMilli())
			break
		}
	}
	if err := c.members.Advance(ctx, uc.GetRootEpoch()); err != nil {
		c.logger.WithContext(ctx).Warn("failed to republish the admitted root peers, will retry", "error", err.Error())
		c.catchup.RetryLater(time.Second)
	}
	c.noteShardConfSwitch(ctx, uc)
}

// noteShardConfSwitch logs the first authenticated certificate of the next shard configuration, once.
// It marks the root's switch, not this node's handling of the certificate: from then on the root
// certifies the shard under the next configuration, and the next file can be made
// BFT_SHARD_CONF_FILE. Before it, the root may still answer a handshake with a certificate of the
// current configuration.
func (c *BFTClientImpl) noteShardConfSwitch(ctx context.Context, uc *types.UnicityCertificate) {
	if c.nextShardConfHash == nil || !bytes.Equal(uc.ShardConfHash, c.nextShardConfHash) ||
		!c.nextShardConfSeen.CompareAndSwap(false, true) {
		return
	}
	c.logger.WithContext(ctx).Info("First certificate of the next shard configuration authenticated: "+
		"BFT_NEXT_SHARD_CONF_FILE can now become BFT_SHARD_CONF_FILE",
		"partitionRound", uc.GetRoundNumber(),
		"rootRound", uc.GetRootRoundNumber(),
		"shardConfHash", hex.EncodeToString(uc.ShardConfHash))
}

// ProofTopology returns the optional independently pinned topology (nil: none configured).
func (c *BFTClientImpl) ProofTopology() proofmaterial.TopologyProvider { return c.proofTopology }

// SealVerifier returns the client's trusted seal verifier (authority resolved from the
// admitted trust history) for re-authenticating stored material.
func (c *BFTClientImpl) SealVerifier(ctx context.Context) types.SealVerifier {
	return c.authn.sealVerifier(ctx)
}

// SetProofMaterialSink sets the consumer of published proof material (A4 wires the
// retained-view catalog here). Safe to call before or after Start; nil resets to discard.
func (c *BFTClientImpl) SetProofMaterialSink(sink proofmaterial.Sink) {
	if sink == nil {
		c.proofSink.Store(nil)
		return
	}
	c.proofSink.Store(&sink)
}

// SetProofTopologyProvider sets the optional trusted topology source used to validate
// partition views. Call before Start.
func (c *BFTClientImpl) SetProofTopologyProvider(p proofmaterial.TopologyProvider) {
	c.proofTopology = p
}

// stagePartitionView validates the sidecar of an already authenticated UC and stages it.
// Every failure only means missing proof material (metric + bounded log).
func (c *BFTClientImpl) stagePartitionView(ctx context.Context, cr *certification.CertificationResponse) {
	if cr.PartitionView == nil {
		return // legacy v1 response, or v2 with null view
	}
	c.stagePartitionViewOp(ctx, c.authn.begin(ctx), cr)
}

// stagePartitionViewOp is stagePartitionView within the intake operation "op".
func (c *BFTClientImpl) stagePartitionViewOp(ctx context.Context, op *authOp, cr *certification.CertificationResponse) {
	if cr.PartitionView == nil {
		return
	}
	if proofmaterial.IsUnshardedUC(&cr.UC) {
		// the UC of an unsharded partition is complete by itself: the sidecar of a one-leaf
		// partition is neither validated, staged, persisted nor served
		metrics.BFTPartitionViewTotal.WithLabelValues("unsharded_skipped").Inc()
		return
	}
	result, view, err := proofmaterial.ValidateView(cr.PartitionView, &cr.UC, op.sealVerifier(), c.proofTopology)
	metrics.BFTPartitionViewTotal.WithLabelValues(result).Inc()
	if err != nil {
		c.logger.WithContext(ctx).Warn("Ignoring partition view sidecar",
			"result", result, "error", truncate(err.Error(), 200), "rootRound", cr.UC.GetRootRoundNumber())
		return
	}
	digest, _, err := proofmaterial.DigestOfUC(&cr.UC)
	if err != nil {
		return
	}
	c.proofStaging.Put(digest, view)
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

const maxPublishedTracked = 16

// publishProofMaterial hands the accepted UC (with its staged view, if any) to the sink.
// Sink failures never affect certification.
func (c *BFTClientImpl) publishProofMaterial(ctx context.Context, uc *types.UnicityCertificate, kind proofmaterial.Kind, blockNumber uint64, hasBlock bool) {
	digest, ucBytes, err := proofmaterial.DigestOfUC(uc)
	if err != nil {
		c.logger.WithContext(ctx).Warn("Not publishing proof material", "error", err.Error())
		return
	}
	view, _ := c.proofStaging.Get(digest)
	c.deliverProofMaterial(ctx, &proofmaterial.Material{
		Kind: kind, UC: uc, UCBytes: ucBytes, UCDigest: digest,
		PartitionView: view, BlockNumber: blockNumber, HasBlock: hasBlock,
	})
}

func (c *BFTClientImpl) deliverProofMaterial(ctx context.Context, m *proofmaterial.Material) {
	// The UC is tracked as accepted from now on; its view counts as delivered only once
	// the sink has accepted it, so a failed fill stays eligible for later duplicates.
	c.trackPublished(m.UCDigest, false)

	sink := c.proofSink.Load()
	if sink == nil {
		return
	}
	if err := (*sink).PublishProofMaterial(ctx, m); err != nil {
		c.logger.WithContext(ctx).Warn("Publishing proof material failed",
			"kind", m.Kind.String(), "error", err.Error())
		return
	}
	if len(m.PartitionView) > 0 {
		c.trackPublished(m.UCDigest, true)
	}
}

// trackPublished records an accepted UC; viewDelivered only ever moves to true.
func (c *BFTClientImpl) trackPublished(d proofmaterial.Digest, viewDelivered bool) {
	c.publishedMu.Lock()
	defer c.publishedMu.Unlock()
	if c.published == nil {
		c.published = map[proofmaterial.Digest]bool{}
	}
	prev, seen := c.published[d]
	if !seen {
		c.publishedFIFO = append(c.publishedFIFO, d)
		if len(c.publishedFIFO) > maxPublishedTracked {
			delete(c.published, c.publishedFIFO[0])
			c.publishedFIFO = c.publishedFIFO[1:]
		}
	}
	c.published[d] = prev || viewDelivered
}

// publishSidecarFill handles a duplicate delivery of an already published UC which
// carried a valid view the earlier publication lacked. The UC must be the one this
// client already accepted and published; nothing is re-executed.
func (c *BFTClientImpl) publishSidecarFill(ctx context.Context, uc *types.UnicityCertificate) {
	digest, ucBytes, err := proofmaterial.DigestOfUC(uc)
	if err != nil {
		return
	}
	view, ok := c.proofStaging.Get(digest)
	if !ok {
		return
	}
	c.publishedMu.Lock()
	hadView, seen := c.published[digest]
	c.publishedMu.Unlock()
	if !seen || hadView {
		return
	}
	c.deliverProofMaterial(ctx, &proofmaterial.Material{
		Kind: proofmaterial.KindSidecarFill, UC: uc, UCBytes: ucBytes, UCDigest: digest, PartitionView: view,
	})
}

func (c *BFTClientImpl) publishFatalError(ctx context.Context, err error) {
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		c.logger.WithContext(ctx).Info("Ignoring finalization cancellation during BFT client shutdown")
		return
	}
	c.finalizationFailed.Store(true)
	if c.eventBus != nil {
		c.eventBus.Publish(events.TopicFatalError, events.FatalErrorEvent{
			Source: "bft",
			Error:  err.Error(),
		})
	}
}

func (c *BFTClientImpl) finalizeCertifiedDurableProposalLocked(ctx context.Context, uc *types.UnicityCertificate) (bool, error) {
	if uc == nil || uc.InputRecord == nil {
		return false, nil
	}
	if c.roundManager == nil {
		return false, errors.New("round manager is not initialized")
	}
	localRoot, localBlockNumber, err := c.roundManager.CommittedRoot(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to read local committed SMT state: %w", err)
	}
	if uc.GetRoundNumber() == 0 && len(uc.InputRecord.Hash) == 0 && localBlockNumber == nil {
		return false, nil
	}
	if bytes.Equal(localRoot, uc.InputRecord.Hash) {
		// An unchanged root is an empty round. It is already committed when the local block is that round or later; otherwise it is finalized only
		// if the stored proposal is exactly the certified one: this round, this root.
		round := api.NewBigIntFromUint64(uc.GetRoundNumber())
		if localBlockNumber != nil && localBlockNumber.Cmp(round.Int) >= 0 {
			return false, nil
		}
		if finalizer, ok := c.roundManager.(EmptyRoundFinalizer); ok && finalizer.FinalizesEmptyRoundsFromCertificate() {
			return c.finalizeDurableProposalFromUC(ctx, uc)
		}
		loader, ok := c.roundManager.(DurableProposalLoader)
		if !ok {
			return false, nil
		}
		block, found, err := loader.LoadDurableProposal(ctx, round)
		if err != nil {
			return false, fmt.Errorf("failed to load durable proposal for round %s: %w", round.String(), err)
		}
		if !found || block == nil {
			// The round can already be finalized in storage while the local height is still one behind,
			// for example when a previous leader finalized it after this node synced. Finalizing it again
			// advances the local height, which the next request requires.
			checker, ok := c.roundManager.(FinalizedRoundChecker)
			if !ok {
				return false, nil
			}
			finalized, err := checker.IsFinalizedWithRoot(ctx, round, api.HexBytes(uc.InputRecord.Hash))
			if err != nil {
				return false, fmt.Errorf("failed to check finalized block for round %s: %w", round.String(), err)
			}
			if !finalized {
				return false, nil
			}
		} else if block.Index.Cmp(round.Int) != 0 || !bytes.Equal(block.RootHash, uc.InputRecord.Hash) {
			return false, nil
		}
	}
	return c.finalizeDurableProposalFromUC(ctx, uc)
}

// reconcileRepeatedUC ensures a returning leader has the state certified by
// this UC before it can abandon a proposal or start collecting at a newer time.
func (c *BFTClientImpl) reconcileRepeatedUC(ctx context.Context, uc *types.UnicityCertificate) (bool, error) {
	localRoot, localRound, err := c.roundManager.CommittedRoot(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to read committed state for repeat UC: %w", err)
	}
	certifiedRound := api.NewBigIntFromUint64(uc.GetRoundNumber())
	if matchesCertifiedState(uc, certifiedRound, localRoot, localRound) {
		return false, nil
	}

	// Recover only forward. A conflicting root at the same or a newer
	// committed height cannot be repaired by replaying the certified leaves.
	if localRound == nil || localRound.Cmp(certifiedRound.Int) < 0 {
		recovered, err := c.finalizeDurableProposalFromUC(ctx, uc)
		if err != nil {
			return false, fmt.Errorf("failed to recover certified proposal on repeat UC: %w", err)
		}
		if recovered {
			// A session cancelled meanwhile (demotion) is not a fault of the local state.
			if err := ctx.Err(); err != nil {
				return false, err
			}
			localRoot, localRound, err = c.settledCommittedRoot(ctx)
			if err != nil {
				return false, fmt.Errorf("failed to read recovered committed state for repeat UC: %w", err)
			}
			if matchesCertifiedState(uc, certifiedRound, localRoot, localRound) {
				return true, nil
			}
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if localRound == nil || localRound.Cmp(certifiedRound.Int) < 0 {
				// Storage holds the block as finalized, but the settled local state is still below it,
				// for example when the disk backend marked the block finalized and then failed to commit
				// the snapshot. FinalizeCertifiedProposal does not apply a finalized block again, so every
				// later repeat UC would end here. A restart replays finalized blocks into the SMT, except
				// on a single-active RocksDB node whose very first snapshot failed: startup refuses an empty
				// disk with finalized history, and the node must be seeded from a checkpoint or a synced peer.
				err = fmt.Errorf("%w: repeat UC round %s is finalized in storage, local state is round %v root %x; "+
					"a restart replays finalized blocks, but a single-active RocksDB node with no committed block "+
					"must first be seeded from a checkpoint or a synced peer",
					ErrCertifiedStateMismatch, certifiedRound, localRound, localRoot)
				c.logger.WithContext(ctx).Error("Recovered certified proposal did not reach the committed state",
					"ucRound", certifiedRound.String(),
					"error", err.Error())
				metrics.BFTErrorsTotal.Inc()
				c.publishFatalError(ctx, err)
				return false, err
			}
			// The local state moved past the certified round meanwhile: not a state left behind, so
			// it is reported as the mismatch below.
		}
	}

	return false, fmt.Errorf("%w: repeat UC certifies round %s root %x, local state is round %v root %x",
		ErrCertifiedStateMismatch, certifiedRound, uc.InputRecord.Hash, localRound, localRoot)
}

// finalizationLocker is implemented by a round manager whose finalizations commit the SMT under a lock.
type finalizationLocker interface {
	FinalizationReadLock() func()
}

// settledCommittedRoot reads the committed state once no finalization holds the round manager's
// finalization lock, so a commit that is still running is not taken for a state left behind.
func (c *BFTClientImpl) settledCommittedRoot(ctx context.Context) ([]byte, *api.BigInt, error) {
	if locker, ok := c.roundManager.(finalizationLocker); ok {
		unlock := locker.FinalizationReadLock()
		defer unlock()
	}
	return c.roundManager.CommittedRoot(ctx)
}

func matchesCertifiedState(uc *types.UnicityCertificate, certifiedRound *api.BigInt, localRoot []byte, localRound *api.BigInt) bool {
	if uc.GetRoundNumber() == 0 && len(uc.InputRecord.Hash) == 0 && localRound == nil {
		return true // BFT uses empty bytes for the genesis/no-state root
	}
	return localRound != nil && localRound.Cmp(certifiedRound.Int) == 0 && bytes.Equal(localRoot, uc.InputRecord.Hash)
}

func (c *BFTClientImpl) finalizeDurableProposalFromUC(ctx context.Context, uc *types.UnicityCertificate) (bool, error) {
	finalizer, ok := c.roundManager.(DurableProposalFinalizer)
	if !ok {
		return false, nil
	}
	ucCbor, err := types.Cbor.Marshal(uc)
	if err != nil {
		c.logger.WithContext(ctx).Error("Failed to encode unicity certificate",
			"error", err.Error())
		return false, fmt.Errorf("failed to encode unicity certificate: %w", err)
	}
	recovered, err := finalizer.FinalizeCertifiedProposal(ctx,
		api.NewBigIntFromUint64(uc.GetRoundNumber()),
		api.HexBytes(append([]byte(nil), uc.InputRecord.Hash...)),
		api.NewHexBytes(ucCbor), c.stagedPartitionView(ucCbor),
	)
	if err != nil {
		return false, err
	}
	return recovered, nil
}

// Only a view staged for these exact encoded certificate bytes can accompany it.
func (c *BFTClientImpl) stagedPartitionView(uc []byte) api.HexBytes {
	view, _ := c.proofStaging.Get(sha256.Sum256(uc))
	return view
}

func (c *BFTClientImpl) abandonProposedBlockLocked(ctx context.Context, reason string) error {
	if c.proposedBlock == nil {
		return nil
	}
	block := c.proposedBlock
	c.logger.WithContext(ctx).Info("Abandoning proposed block",
		"blockNumber", block.Index.String(),
		"rootHash", block.RootHash.String(),
		"reason", reason)
	if abandoner, ok := c.roundManager.(DurableProposalAbandoner); ok {
		if err := abandoner.AbandonDurableProposal(ctx, block); err != nil {
			return fmt.Errorf("failed to abandon durable proposal %s: %w", block.Index.String(), err)
		}
	}
	c.proposedBlock = nil
	c.resumedDurableProposal = false
	return nil
}

func (c *BFTClientImpl) resumeDurableProposalLocked(ctx context.Context, roundNumber *api.BigInt) (bool, error) {
	loader, ok := c.roundManager.(DurableProposalLoader)
	if !ok {
		return false, nil
	}
	block, found, err := loader.LoadDurableProposal(ctx, roundNumber)
	if err != nil {
		return false, fmt.Errorf("failed to load durable proposal for round %s: %w", roundNumber.String(), err)
	}
	if !found {
		return false, nil
	}
	if block == nil {
		return false, fmt.Errorf("durable proposal for round %s is nil", roundNumber.String())
	}
	if block.Index.Cmp(roundNumber.Int) != 0 {
		return false, fmt.Errorf("durable proposal round mismatch: expected %s, got %s", roundNumber.String(), block.Index.String())
	}
	luc := c.luc.Load()
	baseRoot, err := c.verifyLocalRootExtendsLatestUC(ctx, luc)
	if err != nil {
		// In HA a valid stored proposal may be waiting for this node's local
		// backend to catch up. Do not abandon it solely because we are behind.
		return false, err
	}
	valid := proposalExtendsCertifiedState(block, luc, baseRoot)
	if valid && block.ReferenceTime > referenceTimeFromUC(luc) {
		// The proposal was built on a later seal of the same state, so this certificate comes from a root
		// node that lags behind. The proposal may already be certified: keep it, and stay uninitialized
		// until a handshake brings the later certificate.
		return false, fmt.Errorf("stored proposal %s has reference time %d, the certificate is older with seal time %d",
			block.Index.String(), block.ReferenceTime, referenceTimeFromUC(luc))
	}
	valid = valid && block.ReferenceTime == referenceTimeFromUC(luc)
	if valid && len(block.ProposalBaseRoot) == 0 {
		validator, ok := c.roundManager.(DurableProposalValidator)
		if !ok {
			return false, errors.New("cannot validate legacy durable proposal base")
		}
		valid, err = validator.ValidateDurableProposal(ctx, block, baseRoot)
		if err != nil {
			return false, fmt.Errorf("failed to validate durable proposal %s: %w", block.Index.String(), err)
		}
	}
	if !valid {
		abandoner, ok := c.roundManager.(DurableProposalAbandoner)
		if !ok {
			return false, errors.New("cannot abandon obsolete durable proposal")
		}
		if err := abandoner.AbandonDurableProposal(ctx, block); err != nil {
			return false, fmt.Errorf("failed to abandon obsolete durable proposal %s: %w", block.Index.String(), err)
		}
		c.logger.WithContext(ctx).Warn("Abandoned durable proposal built on an obsolete certified state",
			"blockNumber", block.Index.String())
		return false, nil
	}

	c.logger.WithContext(ctx).Info("Resending durable proposal after BFT initialization",
		"blockNumber", block.Index.String(),
		"rootHash", block.RootHash.String())
	c.proposedBlock = block
	c.resumedDurableProposal = true
	c.certRequestTime.Store(time.Now().UnixNano())
	if err := c.sendCertificationRequest(ctx, block); err != nil {
		metrics.BFTErrorsTotal.Inc()
		return true, fmt.Errorf("failed to resend durable proposal %s: %w", block.Index.String(), err)
	}
	return true, nil
}

// proposalExtendsCertifiedState binds the stored block link and, for new proposals,
// the actual snapshot base to the authenticated UC. Genesis uses an empty UC hash
// instead of the local SMT's empty-tree root.
func proposalExtendsCertifiedState(block *models.Block, luc *types.UnicityCertificate, baseRoot []byte) bool {
	if luc == nil || luc.InputRecord == nil {
		return false
	}
	parentMatches := bytes.Equal(block.PreviousBlockHash, luc.InputRecord.Hash)
	if luc.GetRoundNumber() == 0 && len(luc.InputRecord.Hash) == 0 {
		parentMatches = len(block.PreviousBlockHash) == 0 || bytes.Equal(block.PreviousBlockHash, baseRoot)
	}
	return parentMatches && (len(block.ProposalBaseRoot) == 0 || bytes.Equal(block.ProposalBaseRoot, baseRoot))
}

func (c *BFTClientImpl) sendCertificationRequest(ctx context.Context, block *models.Block) error {
	luc, err := c.waitForLatestUC(ctx)
	if err != nil {
		return fmt.Errorf("failed to prepare certification request: %w", err)
	}

	roundNumber := block.Index.Uint64()
	inputRecord, err := c.buildCertificationInputRecord(luc, bytes.Clone(block.RootHash), roundNumber, block.ReferenceTime)
	if err != nil {
		return err
	}
	baseRoot, err := c.verifyLocalRootExtendsLatestUC(ctx, luc)
	if err != nil {
		return err
	}
	if !proposalExtendsCertifiedState(block, luc, baseRoot) {
		return fmt.Errorf("%w: proposal %s has parent %x and snapshot base %x, latest UC root %x",
			ErrCertifiedStateMismatch, block.Index.String(), block.PreviousBlockHash, block.ProposalBaseRoot, luc.InputRecord.Hash)
	}
	c.mu.Lock()
	bftNetwork := c.network
	peer := c.peer
	signer := c.signer
	c.mu.Unlock()
	if bftNetwork == nil || peer == nil || signer == nil {
		return errors.New("BFT client network is not initialized")
	}

	// send new input record for certification
	req := &certification.BlockCertificationRequest{
		PartitionID: c.PartitionID(),
		ShardID:     c.ShardID(),
		NodeID:      peer.ID().String(),
		InputRecord: inputRecord,
	}

	if err = req.Sign(signer); err != nil {
		return fmt.Errorf("failed to sign certification request: %w", err)
	}
	c.logger.WithContext(ctx).Info(fmt.Sprintf("Round %d sending block certification request to root chain, IR hash %X",
		req.InputRecord.RoundNumber, req.InputRecord.Hash))

	c.sentRequest = &sentRequest{block: c.proposedBlock, req: req, sentAt: c.clock()}
	return c.deliverRequest(ctx, req, luc)
}

// deliverRequest sends a signed certification request to root nodes of the epoch of luc.
func (c *BFTClientImpl) deliverRequest(ctx context.Context, req *certification.BlockCertificationRequest, luc *types.UnicityCertificate) error {
	if c.deliver != nil {
		return c.deliver(ctx, req, luc)
	}
	c.mu.Lock()
	bftNetwork := c.network
	c.mu.Unlock()
	if bftNetwork == nil {
		return errors.New("BFT client network is not initialized")
	}
	tb, err := c.authn.trustBase(ctx, luc.GetRootEpoch())
	if err != nil {
		return err
	}
	rootIDs, err := rootNodesSelector(luc, tb, defaultNofRootNodes)
	if err != nil {
		return fmt.Errorf("selecting root nodes: %w", err)
	}
	return bftNetwork.Send(ctx, req, rootIDs...)
}

func (c *BFTClientImpl) clock() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

const (
	// maxResendInterval bounds resendInterval, and is the interval when the T2 timeout is not known.
	maxResendInterval = 5 * time.Second
	// maxRequestResends is how many times one request is sent again.
	maxRequestResends = 10
)

// resendInterval is the least time between two deliveries of the same request. A resend helps only if it
// arrives before the root chain times the round out, so it is a fraction of the T2 timeout of the shard.
// The shard can switch to the next configuration at any time, so the shorter timeout of the two counts.
func (c *BFTClientImpl) resendInterval() time.Duration {
	interval := maxResendInterval
	for _, conf := range []*types.PartitionDescriptionRecord{c.conf.ShardConf, c.conf.NextShardConf} {
		if conf != nil && conf.T2Timeout > 0 {
			interval = min(interval, conf.T2Timeout/5)
		}
	}
	return interval
}

// sentRequest is a signed certification request with the proposal it was made for. It is outstanding
// while that proposal is the proposed block: every path that ends the round clears or replaces it.
type sentRequest struct {
	block   *models.Block
	req     *certification.BlockCertificationRequest
	sentAt  time.Time // of the last delivery
	resends int
}

// resendRequestLocked sends the outstanding certification request again when the root chain repeats
// the certificate this client holds and still waits for the round of the request. That is the reply
// to the inactivity handshake, and it means that no root round has certified the request: it may have
// been lost, and without a resend the round would stand still until the root chain times it out.
//
// The same signed bytes are sent, never a new signature, so the root chain can not see two different
// requests of this node for a round. A root node that already holds the request refuses the copy.
func (c *BFTClientImpl) resendRequestLocked(ctx context.Context, luc *types.UnicityCertificate, tr *certification.TechnicalRecord) {
	if c.conf == nil || !c.conf.ResendCertificationRequest {
		return
	}
	sent := c.sentRequest
	if sent == nil || c.proposedBlock == nil || sent.block != c.proposedBlock || tr == nil || sent.req.InputRecord.RoundNumber != tr.Round {
		return
	}
	now := c.clock()
	if sent.resends >= maxRequestResends || now.Sub(sent.sentAt) < c.resendInterval() {
		return
	}
	sent.resends++
	sent.sentAt = now
	c.logger.WithContext(ctx).Info("Resending the outstanding certification request, the root chain still waits for its round",
		"roundNumber", tr.Round,
		"attempt", sent.resends)
	if err := c.deliverRequest(ctx, sent.req, luc); err != nil {
		metrics.BFTErrorsTotal.Inc()
		c.logger.WithContext(ctx).Warn("Failed to resend the certification request",
			"roundNumber", tr.Round,
			"error", err.Error())
	}
}

// referenceTimeFromUC returns the reference time a round following uc must pin:
// the timestamp of the seal that certified the previous round.
func referenceTimeFromUC(uc *types.UnicityCertificate) uint64 {
	if uc == nil || uc.UnicitySeal == nil {
		return 0
	}
	return uc.UnicitySeal.Timestamp
}

func (c *BFTClientImpl) buildCertificationInputRecord(luc *types.UnicityCertificate, rootHashBytes []byte, roundNumber uint64, referenceTime uint64) (*types.InputRecord, error) {
	if luc == nil || luc.InputRecord == nil || luc.UnicitySeal == nil {
		return nil, errors.New("latest UC is incomplete")
	}
	// The round built its leaf values from referenceTime. Re-reading the latest
	// seal here instead would certify a root the leaves do not correspond to
	// whenever a repeat certificate arrived mid-round.
	if referenceTime != luc.UnicitySeal.Timestamp {
		return nil, fmt.Errorf("%w: round reference time %d does not match latest seal timestamp %d",
			ErrStaleCertificationRound,
			referenceTime, luc.UnicitySeal.Timestamp)
	}

	var blockHash []byte
	if !bytes.Equal(rootHashBytes, luc.InputRecord.Hash) {
		blockHash = rootHashBytes
	}

	epoch := luc.InputRecord.Epoch
	if expectedEpoch := c.nextExpectedEpoch.Load(); expectedEpoch > 0 {
		epoch = expectedEpoch
	}

	return &types.InputRecord{
		Version:         1,
		RoundNumber:     roundNumber,
		Epoch:           epoch,
		PreviousHash:    luc.InputRecord.Hash,
		Hash:            rootHashBytes,
		SummaryValue:    []byte{}, // cant be nil if RoundNumber > 0
		Timestamp:       referenceTime,
		BlockHash:       blockHash,
		SumOfEarnedFees: 0,
		ETHash:          nil, // can be nil, not validated
	}, nil
}

func (c *BFTClientImpl) verifyLocalRootExtendsLatestUC(ctx context.Context, luc *types.UnicityCertificate) ([]byte, error) {
	if luc == nil || luc.InputRecord == nil {
		return nil, errors.New("latest UC input record is missing")
	}
	if c.roundManager == nil {
		return nil, errors.New("round manager is not initialized")
	}
	localRoot, localBlockNumber, err := c.roundManager.CommittedRoot(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to read local committed SMT state: %w", err)
	}
	if luc.GetRoundNumber() == 0 && len(luc.InputRecord.Hash) == 0 && localBlockNumber == nil {
		return localRoot, nil
	}
	if localBlockNumber == nil || localBlockNumber.Cmp(api.NewBigIntFromUint64(luc.GetRoundNumber()).Int) != 0 ||
		!bytes.Equal(localRoot, luc.InputRecord.Hash) {
		return nil, fmt.Errorf("%w: local block %v root %x, latest UC block %d root %x",
			ErrCertifiedStateMismatch, localBlockNumber, localRoot, luc.GetRoundNumber(), luc.InputRecord.Hash)
	}
	return localRoot, nil
}

func (c *BFTClientImpl) CertificationRequest(ctx context.Context, block *models.Block) error {
	c.logger.WithContext(ctx).Info("CertificationRequest called",
		"blockNumber", block.Index.String(),
		"rootHash", block.RootHash.String(),
		"lastRootRound", c.lastRootRound.Load())

	if err := c.ensureInitialized(ctx); err != nil {
		return err
	}

	c.ucProcessingMutex.Lock()
	defer c.ucProcessingMutex.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}

	if c.finalizationFailed.Load() {
		return ErrBFTFinalizationFailed
	}

	// The block root is computed for its original block number. If BFT has
	// already moved to another round, this proposal is stale and must be dropped.
	expectedRound := c.nextExpectedRound.Load()
	if expectedRound > 0 {
		blockNumber := block.Index.Uint64()
		if expectedRound != blockNumber {
			c.logger.WithContext(ctx).Warn("Rejecting stale certification request",
				"blockNumber", blockNumber,
				"expectedRound", expectedRound,
				"difference", int64(expectedRound)-int64(blockNumber))
			return fmt.Errorf("%w: expected round %d, got %d", ErrStaleCertificationRound, expectedRound, blockNumber)
		}
		c.logger.WithContext(ctx).Debug("Block number matches root chain expectations",
			"blockNumber", expectedRound)
	} else {
		// No expected round yet - this might be the very first request
		c.logger.WithContext(ctx).Debug("No expected round number from root chain yet, using proposed block number",
			"blockNumber", block.Index.String())
		// If we have a last UC, we can infer the expected round
		if luc := c.luc.Load(); luc != nil {
			// The next round should be the UC round + 1
			inferredRound := luc.GetRoundNumber() + 1
			if inferredRound != block.Index.Uint64() {
				c.logger.WithContext(ctx).Warn("Rejecting stale certification request inferred from last UC",
					"lastUCRound", luc.GetRoundNumber(),
					"inferredRound", inferredRound,
					"proposedRound", block.Index.Uint64())
				return fmt.Errorf("%w: expected round %d, got %d", ErrStaleCertificationRound, inferredRound, block.Index.Uint64())
			}
		}
	}

	c.proposedBlock = block
	c.resumedDurableProposal = false
	c.certRequestTime.Store(time.Now().UnixNano())

	c.logger.WithContext(ctx).Debug("Sending certification request",
		"blockNumber", block.Index.String(),
		"roundNumber", block.Index.Uint64())

	if err := c.sendCertificationRequest(ctx, block); err != nil {
		if errors.Is(err, ErrCertifiedStateMismatch) || errors.Is(err, ErrStaleCertificationRound) {
			// A preflight refusal did not submit this proposal. Its storage
			// owner will abandon it; do not retain it in the UC handler.
			c.proposedBlock = nil
			c.certRequestTime.Store(0)
		}
		c.logger.WithContext(ctx).Error("Failed to send certification request",
			"blockNumber", block.Index.String(),
			"error", err.Error())
		metrics.BFTErrorsTotal.Inc()
		return fmt.Errorf("failed to send certification request: %w", err)
	}

	c.logger.WithContext(ctx).Info("Certification request completed",
		"blockNumber", block.Index.String())
	return nil
}

func (c *BFTClientImpl) waitForLatestUC(ctx context.Context) (*types.UnicityCertificate, error) {
	if luc := c.luc.Load(); luc != nil {
		return luc, nil
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
			if luc := c.luc.Load(); luc != nil {
				return luc, nil
			}
		}
	}
}

func (c *BFTClientImpl) ensureInitialized(ctx context.Context) error {
	if c.status.Load() == normal {
		return nil
	}

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if c.status.Load() == normal {
				return nil
			}
		}
	}
}

// WaitForInitialized blocks until the BFT client has received its first UC and is ready.
// This should be called after Start() and before attempting any certification requests.
func (c *BFTClientImpl) WaitForInitialized(ctx context.Context) error {
	if c.status.Load() == normal {
		return nil
	}

	c.logger.WithContext(ctx).Info("Waiting for BFT client initialization (first UC from root chain)")

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			if ctx.Err() == context.DeadlineExceeded {
				return fmt.Errorf("timeout waiting for BFT client initialization - no UC received from root chain within 30s")
			}
			return ctx.Err()
		case <-ticker.C:
			if c.status.Load() == normal {
				c.logger.WithContext(ctx).Info("BFT client initialized successfully")
				return nil
			}
		}
	}
}

// mergePeerIDs appends the IDs of b that are not in a.
func mergePeerIDs(a, b peer.IDSlice) peer.IDSlice {
	out := append(peer.IDSlice(nil), a...)
	for _, id := range b {
		if !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	return out
}
