package service

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/unicitynetwork/bft-go-base/types"

	"github.com/unicitynetwork/aggregator-go/internal/commitmentcount"
	"github.com/unicitynetwork/aggregator-go/internal/config"
	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/metrics"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/round"
	"github.com/unicitynetwork/aggregator-go/internal/signing"
	smtbackend "github.com/unicitynetwork/aggregator-go/internal/smt/backend"
	"github.com/unicitynetwork/aggregator-go/internal/storage/interfaces"
	"github.com/unicitynetwork/aggregator-go/internal/trustbase"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// Service defines the common interface that all service implementations must satisfy
type Service interface {
	// JSON-RPC methods
	CertificationRequest(ctx context.Context, req *api.CertificationRequest) (*api.CertificationResponse, error)
	GetInclusionProofV2(ctx context.Context, req *api.GetInclusionProofRequestV2) (*api.GetInclusionProofResponseV2, error)
	GetNoDeletionProof(ctx context.Context) (*api.GetNoDeletionProofResponse, error)
	GetBlockHeight(ctx context.Context) (*api.GetBlockHeightResponse, error)
	GetBlock(ctx context.Context, req *api.GetBlockRequest) (*api.GetBlockResponse, error)
	GetBlockRecords(ctx context.Context, req *api.GetBlockRecords) (*api.GetBlockRecordsResponse, error)
	GetHealthStatus(ctx context.Context) (*api.HealthStatus, error)

	TrustBaseService

	// Parent mode specific methods
	SubmitShardRoot(ctx context.Context, req *api.SubmitShardRootRequest) (*api.SubmitShardRootResponse, error)
	GetShardProof(ctx context.Context, req *api.GetShardProofRequest) (*api.GetShardProofResponse, error)
}

type TrustBaseService interface {
	PutTrustBase(ctx context.Context, req *types.RootTrustBaseV1) error
	GetTrustBases(ctx context.Context, from, to uint64) ([]*types.RootTrustBaseV1, error)
	GetLatestTrustBase(ctx context.Context) (*types.RootTrustBaseV1, error)
}

// NewService creates the appropriate service based on sharding mode
func NewService(ctx context.Context, cfg *config.Config, logger *logger.Logger, roundManager round.Manager, commitmentQueue interfaces.CommitmentQueue, storage interfaces.Storage, leaderSelector LeaderSelector) (Service, error) {
	switch cfg.Sharding.Mode {
	case config.ShardingModeStandalone, config.ShardingModeBFTShard:
		rm, ok := roundManager.(*round.RoundManager)
		if !ok {
			return nil, fmt.Errorf("invalid round manager type for mode %s", cfg.Sharding.Mode)
		}
		return NewAggregatorService(cfg, logger, rm, commitmentQueue, storage, leaderSelector), nil
	case config.ShardingModeParent:
		prm, ok := roundManager.(*round.ParentRoundManager)
		if !ok {
			return nil, fmt.Errorf("invalid round manager type for parent mode")
		}
		return NewParentAggregatorService(cfg, logger, prm, storage, leaderSelector), nil
	case config.ShardingModeChild:
		return NewAggregatorService(cfg, logger, roundManager, commitmentQueue, storage, leaderSelector), nil
	default:
		return nil, fmt.Errorf("unsupported sharding mode: %s", cfg.Sharding.Mode)
	}
}

// AggregatorService implements the business logic for the aggregator
type AggregatorService struct {
	config                        *config.Config
	logger                        *logger.Logger
	commitmentQueue               interfaces.CommitmentQueue
	storage                       interfaces.Storage
	roundManager                  round.Manager
	leaderSelector                LeaderSelector
	certificationRequestValidator *signing.CertificationRequestValidator
	trustBaseValidator            *trustbase.TrustBaseValidator

	// commitmentCounts is optional; set once before serving.
	commitmentCounts CommitmentCountReader
	// lastCountWarnNanos is the unix time of the last warning that
	// get_block_height omitted the commitment count.
	lastCountWarnNanos atomic.Int64
}

// CommitmentCountReader reads the shard's commitment counter.
type CommitmentCountReader interface {
	Get(ctx context.Context) (*commitmentcount.Counter, error)
}

// commitmentCountWarnInterval bounds how often get_block_height logs that it
// omitted the commitment count.
const commitmentCountWarnInterval = time.Minute

// commitmentCountReadTimeout bounds get_block_height's counter read, so a slow
// read leaves the method's deadline to the height, which the answer needs. A
// read that runs out omits the count. The read is one document by _id. A var
// so tests can shorten it.
var commitmentCountReadTimeout = time.Second

// SetCommitmentCountReader makes get_block_height report the commitment count.
// It is not safe to call while requests are being served.
func (as *AggregatorService) SetCommitmentCountReader(r CommitmentCountReader) {
	as.commitmentCounts = r
}

type LeaderSelector interface {
	IsLeader(ctx context.Context) (bool, error)
}

// Conversion functions between API and internal model types

// modelToAPIAggregatorRecord converts a stored record for the wire.
func modelToAPIAggregatorRecord(modelRecord *models.AggregatorRecord) *api.AggregatorRecord {
	return &api.AggregatorRecord{
		StateID: modelRecord.StateID,
		CertificationData: api.CertificationData{
			Version:         api.CertificationDataVersion,
			OwnerPredicate:  modelRecord.CertificationData.OwnerPredicate,
			Witness:         modelRecord.CertificationData.Witness,
			SourceStateHash: modelRecord.CertificationData.SourceStateHash,
			TransactionHash: modelRecord.CertificationData.TransactionHash,
			// Without ExpiresAt a consumer cannot perform the request-deadline
			// check; without ReferenceTime it cannot rebuild the leaf value.
			ExpiresAt: modelRecord.CertificationData.ExpiresAt,
		},
		ReferenceTime:         modelRecord.ReferenceTime,
		AggregateRequestCount: modelRecord.AggregateRequestCount,
		BlockNumber:           modelRecord.BlockNumber,
		LeafIndex:             modelRecord.LeafIndex,
		CreatedAt:             modelRecord.CreatedAt,
	}
}

func modelToAPIBlock(modelBlock *models.Block) *api.Block {
	return &api.Block{
		Index:               modelBlock.Index,
		ChainID:             modelBlock.ChainID,
		ShardID:             modelBlock.ShardID,
		Version:             modelBlock.Version,
		ForkID:              modelBlock.ForkID,
		RootHash:            modelBlock.RootHash,
		PreviousBlockHash:   modelBlock.PreviousBlockHash,
		NoDeletionProofHash: modelBlock.NoDeletionProofHash,
		CreatedAt:           modelBlock.CreatedAt,
		UnicityCertificate:  modelBlock.UnicityCertificate,
		ParentFragment:      modelBlock.ParentFragment,
		ParentBlockNumber:   modelBlock.ParentBlockNumber,
	}
}

func modelToAPIHealthStatus(modelHealth *models.HealthStatus) *api.HealthStatus {
	return &api.HealthStatus{
		Status:   modelHealth.Status,
		Role:     modelHealth.Role,
		ServerID: modelHealth.ServerID,
		Sharding: modelHealth.Sharding,
		Details:  modelHealth.Details,
	}
}

// NewAggregatorService creates a new aggregator service
func NewAggregatorService(cfg *config.Config,
	logger *logger.Logger,
	roundManager round.Manager,
	commitmentQueue interfaces.CommitmentQueue,
	storage interfaces.Storage,
	leaderSelector LeaderSelector,
) *AggregatorService {
	var bftShardID types.ShardID
	if cfg.BFT.ShardConf != nil {
		bftShardID = cfg.BFT.ShardConf.ShardID
	}
	return &AggregatorService{
		config:                        cfg,
		logger:                        logger,
		commitmentQueue:               commitmentQueue,
		storage:                       storage,
		roundManager:                  roundManager,
		leaderSelector:                leaderSelector,
		certificationRequestValidator: signing.NewCertificationRequestValidator(cfg.Sharding, bftShardID),
		trustBaseValidator:            trustbase.NewTrustBaseValidator(storage.TrustBaseStorage()),
	}
}

// CertificationRequest handles certification request submission
// ShardValidator exposes the shard routing check used for certification requests.
func (as *AggregatorService) ShardValidator() BatchShardValidator {
	return as.certificationRequestValidator
}

// ProofStatusHint is the unauthenticated hint for a state ID: pending, expired or unknown
// (included is decided by the proof itself). O(1), no I/O; the sets are per node and
// volatile, so another instance, or this one after a restart, answers unknown.
func (as *AggregatorService) ProofStatusHint(stateID api.StateID) api.ProofStatus {
	return as.roundManager.ProofStatus(stateID)
}

func (as *AggregatorService) CertificationRequest(ctx context.Context, req *api.CertificationRequest) (*api.CertificationResponse, error) {
	// Create certificationRequest with aggregate count
	aggregateCount := req.AggregateRequestCount
	if aggregateCount == 0 {
		aggregateCount = 1 // Default to 1 if not specified
	}

	certificationRequest := models.NewCertificationRequestWithAggregate(req.StateID, models.CertificationData{
		OwnerPredicate:  req.CertificationData.OwnerPredicate,
		SourceStateHash: req.CertificationData.SourceStateHash,
		TransactionHash: req.CertificationData.TransactionHash,
		ExpiresAt:       req.CertificationData.ExpiresAt,
		Witness:         req.CertificationData.Witness,
	}, aggregateCount)

	// Validate certificationRequest signature and state ID before assigning any
	// service-managed metadata.
	validationResult := as.certificationRequestValidator.Validate(certificationRequest)
	if validationResult.Status != signing.ValidationStatusSuccess {
		errorMsg := ""
		if validationResult.Error != nil {
			errorMsg = validationResult.Error.Error()
		}
		as.logger.WithContext(ctx).Warn("CertificationData validation failed",
			"stateId", req.StateID,
			"validationStatus", validationResult.Status.String(),
			"error", errorMsg)

		return &api.CertificationResponse{Status: validationResult.Status.String()}, nil
	}

	referenceTime := as.roundManager.CurrentReferenceTime()
	if referenceTime == 0 {
		return &api.CertificationResponse{Status: api.CertificationStatusServiceNotReady}, nil
	}
	// This implements the yellowpaper's effective timeout: for a request
	// Q = (predicate, sourceStateHash, txhash, tau_Q_bar, u) with an optional
	// tau_Q_bar, the effective timeout is tau_a + Delta when the requester
	// omitted one and tau_Q_bar otherwise, where tau_a is the latest
	// consensus-derived reference time at admission and Delta the service's
	// default request lifetime (DEFAULT_REQUEST_TTL). The assigned value is
	// service metadata: it does not alter txhash and is not recorded in the leaf.
	//
	// The check below is the admission check, which the paper permits but does
	// not accept as sufficient -- the authoritative one runs at leaf
	// materialisation against that round's pinned reference time.
	var effectiveTimeout uint64
	deadlineOrigin := metrics.DeadlineOriginExplicit
	if expiresAt := req.CertificationData.ExpiresAt; expiresAt != nil {
		effectiveTimeout = *expiresAt
	} else {
		ttl := uint64(as.config.Processing.RequestTTL() / time.Second)
		if referenceTime > math.MaxUint64-ttl {
			return nil, errors.New("default request deadline overflows uint64")
		}
		effectiveTimeout = referenceTime + ttl
		deadlineOrigin = metrics.DeadlineOriginServiceAssigned
	}
	certificationRequest.EffectiveTimeout = effectiveTimeout

	// Fail fast on a request that is already expired against the reference time
	// rounds are currently pinning. The authoritative check runs again where the
	// leaf is materialised, against that round's pinned reference time.
	if referenceTime >= effectiveTimeout {
		as.logger.WithContext(ctx).Warn("Certification request expired",
			"stateId", req.StateID,
			"timeout", effectiveTimeout,
			"referenceTime", referenceTime)

		return &api.CertificationResponse{Status: api.CertificationStatusRequestExpired}, nil
	}

	if !as.config.Processing.SkipDuplicateCheck {
		// Check if certificationRequest already processed
		existingRecord, err := as.storage.AggregatorRecordStorage().GetByStateID(ctx, req.StateID)
		if err != nil {
			return nil, fmt.Errorf("failed to check existing aggregator record: %w", err)
		}

		if existingRecord != nil {
			return &api.CertificationResponse{
				Status: "STATE_ID_EXISTS",
			}, nil
		}
	}

	// Mark the state ID pending at admission (before queueing, so a round cannot finalize
	// it before the mark exists), idempotently: resubmitting a still-pending request only
	// reaches the queue again, where the leaf deduplication drops the second copy. A
	// request that could not be queued must not stay marked, but only a mark made here is
	// removed, never the original's. A duplicate key keeps the mark only while the existing row
	// is still unprocessed (a concurrent copy queued it); a row a round already processed, and
	// not yet deleted, queues nothing, so an expired request resubmitted over it must not stay
	// pending. A store the caller abandoned after the handoff may still complete and keeps it.
	newlyMarked := as.roundManager.MarkRequestAdmitted(req.StateID, effectiveTimeout)

	// Store certificationRequest
	if err := as.commitmentQueue.Store(ctx, certificationRequest); err != nil {
		if newlyMarked && !as.requestStillQueued(ctx, req.StateID, err) {
			as.roundManager.ClearRequestAdmitted(req.StateID)
		}
		return nil, fmt.Errorf("failed to store certificationRequest: %w", err)
	}

	// Counted here rather than at assignment: expired, duplicate and
	// failed-to-store requests are never admitted, and counting them would
	// misreport the share of traffic relying on the service-assigned deadline.
	deadlineOrigin.Inc()

	as.logger.WithContext(ctx).Log(ctx, logger.LevelTrace, "CertificationData submitted successfully", "stateId", req.StateID)

	return &api.CertificationResponse{Status: "SUCCESS"}, nil
}

// requestStillQueued reports whether a failed Store leaves the request queued (or about to be),
// so that the pending mark made for it is still true.
func (as *AggregatorService) requestStillQueued(ctx context.Context, stateID api.StateID, storeErr error) bool {
	if errors.Is(storeErr, interfaces.ErrStoreInFlight) {
		return true
	}
	if !errors.Is(storeErr, interfaces.ErrDuplicateKey) {
		return false
	}
	// The caller's ctx may be the reason the store failed; the lookup must not depend on it.
	lookupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	existing, err := as.commitmentQueue.GetByStateID(lookupCtx, stateID)
	if err != nil {
		// Unknown: keep the mark, which expires with the request's deadline.
		as.logger.WithContext(ctx).Warn("Could not check the queued duplicate, keeping the pending mark",
			"stateId", stateID, "error", err.Error())
		return true
	}
	return existing != nil && existing.ProcessedAt == nil
}

// RecordBlockNumber returns the number of the block whose records include stateID: the block
// get_block_records lists its aggregator record in (a child block in child mode). Nil, with a nil
// error, when no record of the state is finalized here. One indexed read by state ID.
func (as *AggregatorService) RecordBlockNumber(ctx context.Context, stateID api.StateID) (*api.BigInt, error) {
	record, err := as.storage.AggregatorRecordStorage().GetByStateID(ctx, stateID)
	if err != nil {
		return nil, fmt.Errorf("failed to get aggregator record: %w", err)
	}
	if record == nil {
		return nil, nil
	}
	return record.BlockNumber, nil
}

// GetInclusionProofV2 retrieves a v2 inclusion proof for the given stateId.
// Both standalone and child mode serve proofs against the current certified
// SMT root. In child mode, the local child cert is composed with the stored
// parent fragment and bound to the parent UC.IR.h.
func (as *AggregatorService) GetInclusionProofV2(ctx context.Context, req *api.GetInclusionProofRequestV2) (*api.GetInclusionProofResponseV2, error) {
	if err := as.certificationRequestValidator.ValidateShardID(req.StateID); err != nil {
		return nil, fmt.Errorf("state ID validation failed: %w", err)
	}

	// v2 stateId must be exactly 32 bytes.
	if len(req.StateID) != api.StateTreeKeyLengthBytes {
		return nil, fmt.Errorf("invalid state ID length: expected %d bytes (v2 wire format), got %d",
			api.StateTreeKeyLengthBytes, len(req.StateID))
	}
	key, err := req.StateID.GetTreeKey()
	if err != nil {
		return nil, fmt.Errorf("invalid state ID: %w", err)
	}

	completed := false
	as.recordProofPath(ctx, proofPathRequest)
	defer func() {
		if !completed {
			as.recordProofPath(ctx, proofPathError)
		}
	}()

	smtBackend := as.roundManager.GetSMTBackend()
	if smtBackend == nil {
		return nil, fmt.Errorf("merkle tree not initialized")
	}
	if keyLen := smtBackend.KeyLength(); keyLen != api.StateTreeKeyLengthBits {
		return nil, fmt.Errorf("unexpected SMT key length: got %d bits, want %d", keyLen, api.StateTreeKeyLengthBits)
	}

	publishedProofReader, usesPublishedProofView := smtBackend.(smtbackend.PublishedProofReader)
	if !usesPublishedProofView {
		unlock := as.roundManager.FinalizationReadLock()
		defer unlock()
	}

	// Known-pending requests return the latest finalized UC with an empty proof.
	// This is only a cheap "not ready" response; it does not identify the block
	// where the pending state will eventually finalize.
	if block, ok := as.roundManager.GetKnownNotReadyBlock(req.StateID); ok {
		as.recordProofPath(ctx, proofPathKnownNotReady)
		responseBlockNumber, err := proofBundleBlockNumber(as.config.Sharding.Mode, block)
		if err != nil {
			return nil, err
		}
		as.recordProofPath(ctx, proofPathEmpty)
		completed = true
		return emptyInclusionProofResponse(responseBlockNumber, block), nil
	}

	if as.config != nil && as.config.SMT.PrecomputeProofs {
		if reader, ok := smtBackend.(smtbackend.PrecomputedProofReader); ok {
			response, found, err := reader.GetPrecomputedProofResponse(ctx, req.StateID)
			if err != nil {
				return nil, fmt.Errorf("failed to get precomputed proof response: %w", err)
			}
			if found {
				as.recordProofPath(ctx, proofPathPrecomputedHit)
				completed = true
				return response, nil
			}
		}
	}

	// Bind the UC via the block whose stored rootHash matches the current
	// raw 32-byte SMT root (which also lives in UC.IR.h).
	var childCert *api.InclusionCert
	var rootHash []byte
	if usesPublishedProofView {
		rootHash, err = publishedProofReader.PublishedRoot(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to get published SMT root hash: %w", err)
		}
		certStart := time.Now()
		childCert, err = publishedProofReader.GetPublishedInclusionCertAtRoot(ctx, rootHash, key)
		as.recordProofBuildDuration(ctx, proofBuildSourcePublishedView, proofBuildResultFromPublishedErr(err), time.Since(certStart))
		if errors.Is(err, smtbackend.ErrPublishedProofRootChanged) || errors.Is(err, smtbackend.ErrPublishedProofLeafNotFound) {
			rootHashRaw := api.HexBytes(rootHash)
			block, ok := as.roundManager.GetProofReadyBlockByRoot(rootHashRaw)
			if !ok {
				as.recordProofPath(ctx, proofPathMetadataMiss)
				as.recordProofPath(ctx, proofPathMongoBlock)
				block, err = as.storage.BlockStorage().GetLatestByRootHash(ctx, rootHashRaw)
				if err != nil {
					return nil, fmt.Errorf("failed to get latest block by root hash: %w", err)
				}
				if block == nil {
					return nil, fmt.Errorf("%w: no block found with root hash %s", api.ErrProofNotYetAvailable, rootHashRaw.String())
				}
			}
			responseBlockNumber, err := proofBundleBlockNumber(as.config.Sharding.Mode, block)
			if err != nil {
				return nil, err
			}
			as.recordProofPath(ctx, proofPathEmpty)
			completed = true
			return emptyInclusionProofResponse(responseBlockNumber, block), nil
		}
		if err != nil {
			return nil, fmt.Errorf("failed to build inclusion cert for state ID %s: %w", req.StateID, err)
		}
		as.recordProofPath(ctx, proofPathLiveCert)
	} else {
		rootHash, err = smtBackend.RootHashRaw(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to get SMT root hash: %w", err)
		}
	}
	rootHashRaw := api.HexBytes(rootHash)
	block, record, cacheHit := as.roundManager.GetCachedProofMetadata(req.StateID, rootHashRaw)
	if !cacheHit {
		as.recordProofPath(ctx, proofPathMetadataMiss)
		as.recordProofPath(ctx, proofPathMongoBlock)
		block, err = as.storage.BlockStorage().GetLatestByRootHash(ctx, rootHashRaw)
		if err != nil {
			return nil, fmt.Errorf("failed to get latest block by root hash: %w", err)
		}
		if block == nil {
			return nil, fmt.Errorf("%w: no block found with root hash %s", api.ErrProofNotYetAvailable, rootHashRaw.String())
		}
	} else {
		as.recordProofPath(ctx, proofPathMetadataHit)
	}
	responseBlockNumber, err := proofBundleBlockNumber(as.config.Sharding.Mode, block)
	if err != nil {
		return nil, err
	}

	if !cacheHit {
		as.recordProofPath(ctx, proofPathMongoRecord)
		record, err = as.storage.AggregatorRecordStorage().GetByStateID(ctx, req.StateID)
		if err != nil {
			return nil, fmt.Errorf("failed to get aggregator record: %w", err)
		}
	}
	if record == nil || record.BlockNumber == nil || record.BlockNumber.Cmp(block.Index.Int) > 0 {
		// Non-inclusion is not implemented yet. Return an empty v2 proof
		// payload so verifiers short-circuit with ErrExclusionNotImpl.
		as.recordProofPath(ctx, proofPathEmpty)
		completed = true
		return emptyInclusionProofResponse(responseBlockNumber, block), nil
	}
	if record.Version != 2 {
		return nil, fmt.Errorf("invalid aggregator record version got %d expected 2", record.Version)
	}

	if childCert == nil {
		certStart := time.Now()
		childCert, err = smtBackend.GetInclusionCert(ctx, key)
		as.recordProofBuildDuration(ctx, proofBuildSourceLiveTree, proofBuildResultFromErr(err), time.Since(certStart))
		if err != nil {
			return nil, fmt.Errorf("failed to build inclusion cert for state ID %s: %w", req.StateID, err)
		}
		as.recordProofPath(ctx, proofPathLiveCert)
	}

	cert := childCert
	if as.config.Sharding.Mode == config.ShardingModeChild {
		if block.ParentFragment == nil {
			return nil, fmt.Errorf("current child block %s is missing parent fragment", block.Index.String())
		}
		cert, err = api.ComposeInclusionCert(block.ParentFragment, childCert, rootHash)
		if err != nil {
			return nil, fmt.Errorf("failed to compose child and parent inclusion certs: %w", err)
		}
	}

	certBytes, err := cert.MarshalBinary()
	if err != nil {
		return nil, fmt.Errorf("failed to marshal inclusion cert: %w", err)
	}

	referenceTime := record.ReferenceTime
	proof := &api.InclusionProofV2{
		CertificationData:  record.CertificationData.ToAPI(),
		ReferenceTime:      &referenceTime,
		CertificateBytes:   certBytes,
		UnicityCertificate: types.RawCBOR(block.UnicityCertificate),
	}

	completed = true
	return &api.GetInclusionProofResponseV2{
		BlockNumber:    responseBlockNumber,
		InclusionProof: proof,
	}, nil
}

func emptyInclusionProofResponse(blockNumber uint64, block *models.Block) *api.GetInclusionProofResponseV2 {
	return &api.GetInclusionProofResponseV2{
		BlockNumber: blockNumber,
		InclusionProof: &api.InclusionProofV2{
			CertificationData:  nil,
			CertificateBytes:   nil,
			UnicityCertificate: types.RawCBOR(block.UnicityCertificate),
		},
	}
}

func proofBundleBlockNumber(mode config.ShardingMode, block *models.Block) (uint64, error) {
	if block == nil {
		return 0, fmt.Errorf("missing block for proof bundle")
	}
	if mode != config.ShardingModeChild {
		return block.Index.Uint64(), nil
	}
	if block.ParentBlockNumber == 0 {
		return 0, fmt.Errorf("current child block %s is missing parent block number", block.Index.String())
	}
	return block.ParentBlockNumber, nil
}

// GetNoDeletionProof retrieves the global no-deletion proof
func (as *AggregatorService) GetNoDeletionProof(ctx context.Context) (*api.GetNoDeletionProofResponse, error) {
	// TODO: Implement no-deletion proof generation
	// For now, return a placeholder
	proof := api.NewNoDeletionProof(api.HexBytes("mock_no_deletion_proof"))

	return &api.GetNoDeletionProofResponse{
		NoDeletionProof: proof,
	}, nil
}

// GetBlockHeight retrieves the current block height
func (as *AggregatorService) GetBlockHeight(ctx context.Context) (*api.GetBlockHeightResponse, error) {
	// The counter is read before the height. The height only grows and the
	// counter only advances to finalized blocks, so countedThroughBlock never
	// passes blockNumber in one answer unless the counter is from another chain.
	var (
		counter    *commitmentcount.Counter
		counterErr error
	)
	if as.commitmentCounts != nil {
		readCtx, cancel := context.WithTimeout(ctx, commitmentCountReadTimeout)
		counter, counterErr = as.commitmentCounts.Get(readCtx)
		cancel()
	}

	latestBlockNumber, err := as.storage.BlockStorage().GetLatestNumber(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get latest block number: %w", err)
	}

	resp := &api.GetBlockHeightResponse{BlockNumber: latestBlockNumber}
	if counterErr != nil {
		// The height is the contract; the count is an extra and never fails it.
		as.warnCommitmentsOmitted(ctx, "Failed to read commitment count; get_block_height omits it", "error", counterErr.Error())
		return resp, nil
	}
	// A counter that names no block is not a count to report.
	if counter == nil || counter.CountedThroughBlock == nil {
		return resp, nil
	}
	if latestBlockNumber == nil || latestBlockNumber.Int == nil || counter.CountedThroughBlock.Cmp(latestBlockNumber.Int) > 0 {
		// Left by a chain reset that kept commitment_count: not this chain's count.
		height := "none"
		if latestBlockNumber != nil && latestBlockNumber.Int != nil {
			height = latestBlockNumber.String()
		}
		as.warnCommitmentsOmitted(ctx, "Commitment counter is ahead of the latest finalized block; get_block_height omits it",
			"countedThroughBlock", counter.CountedThroughBlock.String(), "blockNumber", height)
		return resp, nil
	}
	resp.Commitments = &api.CommitmentCount{
		Count:               api.NewBigIntFromUint64(counter.Count),
		CountedThroughBlock: counter.CountedThroughBlock,
	}
	return resp, nil
}

// warnCommitmentsOmitted logs why get_block_height left out the commitment
// count, at most once per commitmentCountWarnInterval across concurrent
// requests.
func (as *AggregatorService) warnCommitmentsOmitted(ctx context.Context, msg string, attrs ...any) {
	now := time.Now().UnixNano()
	last := as.lastCountWarnNanos.Load()
	if last != 0 && now-last < int64(commitmentCountWarnInterval) {
		return
	}
	if as.lastCountWarnNanos.CompareAndSwap(last, now) && as.logger != nil {
		as.logger.WarnContext(ctx, msg, attrs...)
	}
}

// GetBlock retrieves block information
func (as *AggregatorService) GetBlock(ctx context.Context, req *api.GetBlockRequest) (*api.GetBlockResponse, error) {
	var block *models.Block
	var err error

	// Handle "latest" or specific block number
	if req.BlockNumber == "latest" {
		block, err = as.storage.BlockStorage().GetLatest(ctx)
	} else {
		// Parse block number
		var blockNum *api.BigInt
		switch v := req.BlockNumber.(type) {
		case float64:
			blockNum = api.NewBigInt(nil)
			blockNum.SetInt64(int64(v))
		case string:
			blockNum, err = api.NewBigIntFromString(v)
			if err != nil {
				return nil, fmt.Errorf("invalid block number: %w", err)
			}
		default:
			return nil, fmt.Errorf("invalid block number type")
		}

		block, err = as.storage.BlockStorage().GetByNumber(ctx, blockNum)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to get block: %w", err)
	}

	if block == nil {
		return nil, fmt.Errorf("block not found")
	}

	// Calculate total commitments by summing up AggregateRequestCount from all records in this block
	records, err := as.storage.AggregatorRecordStorage().GetByBlockNumber(ctx, block.Index)
	if err != nil {
		return nil, fmt.Errorf("failed to get block commitments: %w", err)
	}

	var totalCommitments uint64
	for _, record := range records {
		totalCommitments += record.AggregateRequestCount
	}

	return &api.GetBlockResponse{
		Block:            modelToAPIBlock(block),
		TotalCommitments: totalCommitments,
	}, nil
}

// GetBlockRecords retrieves all commitments in a block
func (as *AggregatorService) GetBlockRecords(ctx context.Context, req *api.GetBlockRecords) (*api.GetBlockRecordsResponse, error) {
	records, err := as.storage.AggregatorRecordStorage().GetByBlockNumber(ctx, req.BlockNumber)
	if err != nil {
		return nil, fmt.Errorf("failed to get block commitments: %w", err)
	}

	// Convert model records to API records
	apiRecords := make([]*api.AggregatorRecord, len(records))
	for i, record := range records {
		apiRecords[i] = modelToAPIAggregatorRecord(record)
	}

	return &api.GetBlockRecordsResponse{
		AggregatorRecords: apiRecords,
	}, nil
}

// GetHealthStatus retrieves the health status of the service
func (as *AggregatorService) GetHealthStatus(ctx context.Context) (*api.HealthStatus, error) {
	// Check if HA is enabled and determine role
	var role string
	if as.leaderSelector != nil {
		isLeader, err := as.leaderSelector.IsLeader(ctx)
		if err != nil {
			as.logger.WithContext(ctx).Warn("Failed to check leadership status", "error", err.Error())
			// Don't fail health check on leadership query failure
			isLeader = false
		}

		if isLeader {
			role = api.HealthRoleLeader
		} else {
			role = api.HealthRoleFollower
		}
	} else {
		role = api.HealthRoleStandalone
	}

	sharding := buildShardingHealth(as.config)
	status := models.NewHealthStatus(role, as.config.HA.ServerID, sharding)

	// Add database connectivity check
	if err := as.storage.Ping(ctx); err != nil {
		status.Status = api.HealthStatusUnhealthy
		status.AddDetail("database", "disconnected")
		as.logger.WithContext(ctx).Error("Database health check failed", "error", err.Error())
	} else {
		status.AddDetail("database", "connected")
	}

	// Add commitment queue status and warning if too high
	unprocessedCount, err := as.commitmentQueue.CountUnprocessed(ctx)
	if err != nil {
		status.Status = api.HealthStatusUnhealthy
		status.AddDetail("commitment_queue_status", "error")
		as.logger.WithContext(ctx).Error("Commitment queue health check failed", "error", err.Error())
	} else {
		status.AddDetail("commitment_queue", strconv.FormatInt(unprocessedCount, 10))

		// Add warning if unprocessed count is concerning
		if unprocessedCount > 10000 {
			status.AddDetail("commitment_queue_status", "critical")
			as.logger.WithContext(ctx).Error("Critical: High unprocessed commitment count",
				"count", unprocessedCount)
		} else if unprocessedCount > 5000 {
			status.AddDetail("commitment_queue_status", "warning")
			as.logger.WithContext(ctx).Warn("Warning: Elevated unprocessed commitment count",
				"count", unprocessedCount)
		} else {
			status.AddDetail("commitment_queue_status", "healthy")
		}
	}

	as.addDiskProofReadiness(ctx, status)

	if as.config.Sharding.Mode == config.ShardingModeChild {
		if err := as.roundManager.CheckParentHealth(ctx); err != nil {
			status.Status = api.HealthStatusUnhealthy
			status.AddDetail("parent", "unreachable")
			status.AddDetail("parent_error", err.Error())
			as.logger.WithContext(ctx).Warn("Parent aggregator health check failed", "error", err.Error())
		} else {
			status.AddDetail("parent", "connected")
		}
	}

	return modelToAPIHealthStatus(status), nil
}

func (as *AggregatorService) addDiskProofReadiness(ctx context.Context, status *models.HealthStatus) {
	if as.roundManager == nil || as.storage == nil {
		return
	}
	smtBackend := as.roundManager.GetSMTBackend()
	if smtBackend == nil {
		return
	}
	if _, usesPublishedProofView := smtBackend.(smtbackend.PublishedProofReader); !usesPublishedProofView {
		return
	}
	latest, err := as.storage.BlockStorage().GetLatest(ctx)
	if err != nil {
		as.markDiskProofNotReady(ctx, status, "block_storage_error", err)
		return
	}
	if latest == nil {
		return
	}
	state, err := smtBackend.CommittedState(ctx)
	if err != nil {
		as.markDiskProofNotReady(ctx, status, "disk_smt_state_error", err)
		return
	}
	if state.BlockNumber == nil {
		as.markDiskProofNotReady(ctx, status, "disk_smt_initial_sync", nil)
	}
}

func (as *AggregatorService) markDiskProofNotReady(ctx context.Context, status *models.HealthStatus, reason string, err error) {
	status.Status = api.HealthStatusUnhealthy
	status.AddDetail("ready", "false")
	status.AddDetail("ready_reason", reason)
	if err != nil {
		status.AddDetail("ready_error", err.Error())
		as.logger.WithContext(ctx).Warn("Disk proof readiness check failed", "reason", reason, "error", err.Error())
		return
	}
	as.logger.WithContext(ctx).Warn("Disk proof readiness check NOT_READY", "reason", reason)
}

// buildShardingHealth builds the api.Sharding health payload. In bft-shard
// mode the shard is reported as a bit-string via BFTShardID and the integer
// shard fields are left at zero.
func buildShardingHealth(cfg *config.Config) api.Sharding {
	sharding := api.Sharding{
		Mode: cfg.Sharding.Mode.String(),
	}
	if cfg.Sharding.Mode == config.ShardingModeBFTShard {
		if cfg.BFT.ShardConf != nil {
			sharding.BFTShardID = cfg.BFT.ShardConf.ShardID.String()
		}
		return sharding
	}
	sharding.ShardIDLen = cfg.Sharding.ShardIDLength
	sharding.ShardID = cfg.Sharding.Child.ShardID
	return sharding
}

// SubmitShardRoot - not supported in standalone mode
func (as *AggregatorService) SubmitShardRoot(ctx context.Context, req *api.SubmitShardRootRequest) (*api.SubmitShardRootResponse, error) {
	return nil, fmt.Errorf("submit_shard_root is not supported in standalone mode")
}

// GetShardProof - not supported in standalone mode
func (as *AggregatorService) GetShardProof(ctx context.Context, req *api.GetShardProofRequest) (*api.GetShardProofResponse, error) {
	return nil, fmt.Errorf("get_shard_proof is not supported in standalone mode")
}

// PutTrustBase verifies and stores the trust base.
func (as *AggregatorService) PutTrustBase(ctx context.Context, trustBase *types.RootTrustBaseV1) error {
	if err := as.trustBaseValidator.Verify(ctx, trustBase); err != nil {
		return fmt.Errorf("failed to verify trust base: %w", err)
	}
	return as.storage.TrustBaseStorage().Store(ctx, trustBase)
}

func (as *AggregatorService) GetLatestTrustBase(ctx context.Context) (*types.RootTrustBaseV1, error) {
	return as.storage.TrustBaseStorage().GetLatest(ctx)
}

// GetTrustBases retrieves trust bases within the specified range.
func (as *AggregatorService) GetTrustBases(ctx context.Context, from, to uint64) ([]*types.RootTrustBaseV1, error) {
	return as.storage.TrustBaseStorage().GetTrustBases(ctx, from, to)
}
