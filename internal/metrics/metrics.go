package metrics

import (
	"context"
	"math/big"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// knownMethods is the complete set of registered JSON-RPC method names.
// Any method name not in this set is normalized to "unknown" to prevent
// unbounded label cardinality from arbitrary client input.
var knownMethods = map[string]struct{}{
	"certification_request":      {},
	"get_inclusion_proof.v2":     {},
	"get_inclusion_proofs.v1":    {},
	"get_non_inclusion_proof.v1": {},
	"get_no_deletion_proof":      {},
	"get_block_height":           {},
	"get_block":                  {},
	"get_block_records":          {},
	"submit_shard_root":          {},
	"get_shard_proof":            {},
}

// NormalizeMethod returns the method name if it is a known RPC method,
// otherwise returns "unknown".
func NormalizeMethod(method string) string {
	if _, ok := knownMethods[method]; ok {
		return method
	}
	return "unknown"
}

var (
	commitmentQueueBacklogMu       sync.RWMutex
	commitmentQueueBacklogCountFn  func(context.Context) (int64, error)
	commitmentQueueBacklogLastRead atomic.Int64

	smtNodesPersistedMu       sync.RWMutex
	smtNodesPersistedCountFn  func(context.Context) (int64, error)
	smtNodesPersistedLastRead atomic.Int64
)

// SetCommitmentQueueBacklogFunc registers a callback used by the commitment
// backlog GaugeFunc. The callback runs on Prometheus scrape.
func SetCommitmentQueueBacklogFunc(fn func(context.Context) (int64, error)) {
	commitmentQueueBacklogMu.Lock()
	defer commitmentQueueBacklogMu.Unlock()
	commitmentQueueBacklogCountFn = fn
}

func getCommitmentQueueBacklog() float64 {
	commitmentQueueBacklogMu.RLock()
	fn := commitmentQueueBacklogCountFn
	commitmentQueueBacklogMu.RUnlock()

	if fn == nil {
		return float64(commitmentQueueBacklogLastRead.Load())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	count, err := fn(ctx)
	if err != nil || count < 0 {
		return float64(commitmentQueueBacklogLastRead.Load())
	}

	commitmentQueueBacklogLastRead.Store(count)
	return float64(count)
}

// SetSMTNodesPersistedCountFunc registers a callback used by the SMT persisted
// nodes GaugeFunc. The callback runs on Prometheus scrape, not on finalize path.
func SetSMTNodesPersistedCountFunc(fn func(context.Context) (int64, error)) {
	smtNodesPersistedMu.Lock()
	defer smtNodesPersistedMu.Unlock()
	smtNodesPersistedCountFn = fn
}

func getSMTNodesPersistedCount() float64 {
	smtNodesPersistedMu.RLock()
	fn := smtNodesPersistedCountFn
	smtNodesPersistedMu.RUnlock()

	if fn == nil {
		return float64(smtNodesPersistedLastRead.Load())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	count, err := fn(ctx)
	if err != nil || count < 0 {
		return float64(smtNodesPersistedLastRead.Load())
	}

	smtNodesPersistedLastRead.Store(count)
	return float64(count)
}

// SetBlockHeight updates the current finalized block height gauge.
func SetBlockHeight(height *big.Int) {
	if height == nil {
		return
	}
	v, _ := new(big.Float).SetInt(height).Float64()
	BlockHeight.Set(v)
}

var (
	HTTPRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "aggregator_http_requests_total",
			Help: "Total JSON-RPC requests by method and result.",
		},
		[]string{"method", "result"},
	)

	HTTPRequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "aggregator_http_request_duration_seconds",
			Help:    "JSON-RPC request latency by method.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"method"},
	)

	BlockCreationDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "aggregator_block_creation_duration_seconds",
			Help:    "Time from round start to block finalized.",
			Buckets: []float64{1.0, 1.1, 1.2, 1.3, 1.5, 1.8, 2.2, 2.6, 3.0},
		},
	)

	BlockHeight = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "aggregator_block_height",
			Help: "Latest finalized block height.",
		},
	)

	RoundCommitments = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "aggregator_round_commitments",
			Help:    "Commitments processed per round.",
			Buckets: []float64{0, 1, 10, 100, 500, 1000, 5000, 10000, 50000, 100000},
		},
	)

	CommitmentQueueBacklog = promauto.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "aggregator_commitment_queue_backlog",
			Help: "Total unprocessed commitments in Redis consumer group (pending + lag).",
		},
		getCommitmentQueueBacklog,
	)

	CommitmentsProcessedTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "aggregator_commitments_processed_total",
			Help: "Cumulative commitments finalized in blocks.",
		},
	)

	// CommitmentsDroppedTotal counts drop events for commitments that were
	// accepted at submit but will never reach a block. Without it a node can
	// discard an arbitrary volume of acknowledged work with nothing visible on
	// a dashboard. It counts events rather than distinct commitments: if the
	// queue ack fails, the commitment is retried and counted again next round.
	CommitmentsDroppedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "aggregator_commitments_dropped_total",
			Help: "Cumulative drop events for commitments that will never be included in a block.",
		},
		[]string{"reason"},
	)

	// The drop reasons are resolved once, at init. The increments below happen
	// while roundMutex is held, so they must not pay for a CounterVec label
	// lookup (an RLock plus a map hash) on every dropped commitment.
	CommitmentsDroppedExpired   = CommitmentsDroppedTotal.WithLabelValues("expired")
	CommitmentsDroppedDuplicate = CommitmentsDroppedTotal.WithLabelValues("duplicate")
	CommitmentsDroppedRejected  = CommitmentsDroppedTotal.WithLabelValues("rejected")

	// CertificationRequestsByDeadline splits accepted requests by whether the
	// requester supplied an exclusive deadline or the service assigned one from
	// DEFAULT_REQUEST_TTL. Both forms are specified -- the yellowpaper's request
	// timeout is optional -- so this is operational visibility, not a migration
	// counter: it shows what share of traffic depends on the service's default
	// lifetime, which is the knob that decides how long those requests stay
	// admissible.
	CertificationRequestsByDeadline = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "aggregator_certification_requests_by_deadline_total",
			Help: "Accepted certification requests by deadline origin (explicit or service_assigned).",
		},
		[]string{"origin"},
	)

	// Resolved once, as for the drop reasons above. Increment these only after
	// the request is actually accepted -- an expired or duplicate request was
	// never admitted and must not be counted.
	DeadlineOriginExplicit        = CertificationRequestsByDeadline.WithLabelValues("explicit")
	DeadlineOriginServiceAssigned = CertificationRequestsByDeadline.WithLabelValues("service_assigned")

	BFTCertificationDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "aggregator_bft_certification_duration_seconds",
			Help:    "Time from BFT proposal to UC received.",
			Buckets: []float64{1.0, 1.1, 1.2, 1.3, 1.4, 1.5, 1.6, 1.7, 1.8, 1.9, 2.0},
		},
	)

	// BFTCertificationResponsesTotal counts certification response messages received
	// from the BFT root (one per root->shard message, whatever its protocol version).
	BFTCertificationResponsesTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "aggregator_bft_certification_responses_total",
			Help: "Certification response messages received from the BFT root, by shard.",
		},
		[]string{"shard"},
	)

	// BFTCertificationResponseNonProgressTotal counts responses which certify no new shard
	// block: the shard input record round does not advance beyond the newest one received. It
	// covers re-deliveries, timeout repeats and any extra traffic carrying an advancing root round.
	BFTCertificationResponseNonProgressTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "aggregator_bft_certification_response_nonprogress_total",
			Help: "Certification responses that certify no new shard block, by shard.",
		},
		[]string{"shard"},
	)

	// BFTStaleUCTotal counts authentic certificates the client had already moved past (a lagging root's answer); they are ignored.
	BFTStaleUCTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "aggregator_bft_stale_uc_total",
			Help: "Stale unicity certificates ignored (older than the held one), by shard.",
		},
		[]string{"shard"},
	)

	// BFTHandshakesTotal counts handshakes sent to the root; each may legitimately be answered by a
	// re-delivery of the last certification response.
	BFTHandshakesTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "aggregator_bft_handshakes_total",
			Help: "Handshakes sent to the BFT root, by shard.",
		},
		[]string{"shard"},
	)

	BFTPartitionViewTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "aggregator_bft_partition_view_total",
			Help: "Partition view sidecars received with certification responses by outcome (ok, missing, malformed, invalid, too_large, ...).",
		},
		[]string{"result"},
	)

	// PartitionViewPruneTotal counts the cleanups of superseded partition view sidecars in block
	// documents by outcome (ok, error). A cleanup failure never fails finalization; it is retried by the
	// next finalization or startup.
	PartitionViewPruneTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "aggregator_partition_view_prune_total",
			Help: "Cleanups of superseded partition views stored in block documents, by outcome (ok, error).",
		},
		[]string{"result"},
	)

	// PartitionViewPrunedBlocksTotal counts the block documents whose superseded view was removed.
	PartitionViewPrunedBlocksTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "aggregator_partition_view_pruned_blocks_total",
			Help: "Block documents whose superseded partition view was removed.",
		},
	)

	ProofViewPublicationTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "aggregator_proofview_publication_total",
			Help: "Retained finalized proof view publications by outcome.",
		},
		[]string{"result"},
	)

	ProofStatusPending = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "aggregator_proof_status_pending",
			Help: "State IDs currently marked pending (admitted, not yet in a published certified state).",
		},
	)

	ProofStatusExpired = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "aggregator_proof_status_expired_remembered",
			Help: "Recently expired state IDs currently remembered (bounded by count and TTL).",
		},
	)

	ProofStatusPendingRejected = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "aggregator_proof_status_pending_rejected_total",
			Help: "Requests not tracked as pending because the pending entry cap was reached.",
		},
	)

	ProofStatusExpiredEvictions = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "aggregator_proof_status_expired_evictions_total",
			Help: "Expired state IDs forgotten because of the count or TTL cap.",
		},
	)

	ProofStatusServedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "aggregator_proof_status_served_total",
			Help: "Proof status hints served by method and status.",
		},
		[]string{"method", "status"},
	)

	BFTErrorsTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "aggregator_bft_errors_total",
			Help: "BFT certification failures.",
		},
	)

	RoundPreparationDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "aggregator_round_preparation_duration_seconds",
			Help:    "Standalone/parent: time from round start to BFT proposal sent.",
			Buckets: []float64{.05, .1, .25, .5, 1, 2.5, 5, 10},
		},
	)

	RoundFinalizationDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "aggregator_round_finalization_duration_seconds",
			Help:    "All modes: time from proof/UC received to block stored and SMT snapshot committed.",
			Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1},
		},
	)

	ParentRootSubmissionDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "aggregator_parent_root_submission_duration_seconds",
			Help:    "Child: time to submit shard root hash to parent aggregator.",
			Buckets: []float64{.01, .025, .05, .1, .25, .5, 1, 2.5, 5},
		},
	)

	ParentProofWaitDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "aggregator_parent_proof_wait_duration_seconds",
			Help:    "Child: time from root submitted to inclusion proof received from parent.",
			Buckets: []float64{.1, .25, .5, 1, 2, 5, 10, 30},
		},
	)

	ProofReadinessDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "aggregator_proof_readiness_seconds",
			Help:    "Commitment proof-readiness time (commitment created -> block finalized).",
			Buckets: []float64{.25, .5, .75, 1.0, 1.2, 1.4, 1.6, 1.8, 2.0, 2.2, 2.5, 3.0, 4.0, 5.0, 10.0},
		},
	)

	ProofReadinessMedian = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "aggregator_proof_readiness_median_seconds",
			Help: "Per-round median commitment proof-readiness time (commitment created -> block finalized).",
		},
	)

	ProofReadinessP95 = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "aggregator_proof_readiness_p95_seconds",
			Help: "Per-round p95 commitment proof-readiness time (commitment created -> block finalized).",
		},
	)

	InclusionProofPathTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "aggregator_inclusion_proof_path_total",
			Help: "Inclusion proof requests and internal proof-path decisions.",
		},
		[]string{"path"},
	)

	SMTInclusionCertBuildDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name: "aggregator_smt_inclusion_cert_build_duration_seconds",
			Help: "SMT inclusion certificate construction latency inside get_inclusion_proof.v2; excludes proof-readiness and client polling.",
			Buckets: []float64{
				.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5,
			},
		},
		[]string{"source", "result"},
	)

	ParentProofErrorsTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "aggregator_parent_proof_errors_total",
			Help: "Child: parent proof timeouts and errors.",
		},
	)

	SMTAddLeavesDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "aggregator_smt_addleaves_duration_seconds",
			Help:    "SMT batch update latency.",
			Buckets: prometheus.DefBuckets,
		},
	)

	SMTCommitDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "aggregator_smt_commit_duration_seconds",
			Help:    "SMT snapshot commit latency during block finalization.",
			Buckets: prometheus.DefBuckets,
		},
	)

	SMTBatchMaterializedNodes = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "aggregator_smt_batch_materialized_nodes",
			Help:    "Logical SMT nodes materialized while applying a batch.",
			Buckets: []float64{0, 1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 25000},
		},
	)

	SMTBatchNodeReads = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "aggregator_smt_batch_node_reads",
			Help:    "Physical SMT node reads while applying a batch.",
			Buckets: []float64{0, 1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 25000},
		},
	)

	SMTBatchOverlayEntries = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "aggregator_smt_batch_overlay_entries",
			Help:    "SMT overlay entries produced by a batch.",
			Buckets: []float64{0, 1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 25000},
		},
	)

	SMTBatchOverlayBytes = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "aggregator_smt_batch_overlay_bytes",
			Help:    "Estimated SMT overlay bytes produced by a batch.",
			Buckets: prometheus.ExponentialBuckets(128, 2, 18),
		},
	)

	// Counts recovery actions, not startup attempts. A single startup may emit
	// multiple actions, for example await_finalize followed by finalize_stuck.
	SMTStartupRecoveryActions = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "aggregator_smt_startup_recovery_actions_total",
			Help: "SMT startup recovery actions by outcome.",
		},
		[]string{"action"},
	)

	SMTDiskBatchProofLeaves = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "aggregator_smt_disk_batch_proof_leaves_total",
			Help: "Leaves proven by union-path batch builds on retained disk views.",
		},
	)

	SMTDiskBatchNodeReads = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "aggregator_smt_disk_batch_node_reads_total",
			Help: "Node reads requested by union-path batch proof builds (compare with unique nodes and leaves).",
		},
	)

	SMTDiskBatchUniqueNodes = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "aggregator_smt_disk_batch_unique_nodes_total",
			Help: "Distinct nodes read by union-path batch proof builds.",
		},
	)

	SMTDiskProofSnapshotsActive = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "aggregator_smt_disk_proof_snapshots_active",
			Help: "Currently active disk SMT proof-read RocksDB snapshots.",
		},
	)

	SMTDiskProofSnapshotHoldDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "aggregator_smt_disk_proof_snapshot_hold_duration_seconds",
			Help:    "How long disk SMT proof-read RocksDB snapshots are held.",
			Buckets: prometheus.DefBuckets,
		},
	)

	RedisCommitmentQueueOperationDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "aggregator_redis_commitment_queue_operation_duration_seconds",
			Help:    "Redis commitment queue operation latency.",
			Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
		},
		[]string{"operation"},
	)

	SMTNodesPersistedTotal = promauto.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "aggregator_smt_nodes_persisted_total",
			Help: "Approximate finalized aggregator-record (SMT leaf) count per shard via Mongo EstimatedDocumentCount; a per-shard growth proxy (leaves, not RocksDB internal nodes).",
		},
		getSMTNodesPersistedCount,
	)

	IsLeader = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "aggregator_is_leader",
			Help: "1 if this node is the HA leader, else 0.",
		},
	)

	LeaderTransitionsTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "aggregator_leader_transitions_total",
			Help: "Total leadership changes (gain or loss).",
		},
	)

	// The commitment count gauges are set after each indexer step on this
	// node; only the node that steps (the HA leader) keeps them current.
	CommitmentCountBlock = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "aggregator_commitment_count_block",
			Help: "Last finalized block the shard's commitment count includes (countedThroughBlock). Current only on the node that advances the count (the HA leader); other nodes keep their last value.",
		},
	)

	CommitmentCountLagBlocks = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "aggregator_commitment_count_lag_blocks",
			Help: "Latest finalized block minus the block the commitment count includes. Current only on the node that advances the count (the HA leader); other nodes keep their last value.",
		},
	)

	CommitmentCountStalled = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "aggregator_commitment_count_stalled",
			Help: "1 while the commitment count is stopped before a block it cannot count (one that does not link, has no readable certificate or has no proposalId) or because the counter is ahead of the latest finalized block, else 0. Current only on the node that advances the count (the HA leader); other nodes keep their last value.",
		},
	)
)
