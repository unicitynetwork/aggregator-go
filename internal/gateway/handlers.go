package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/unicitynetwork/aggregator-go/internal/longpoll"
	"github.com/unicitynetwork/aggregator-go/internal/metrics"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
	"github.com/unicitynetwork/aggregator-go/pkg/jsonrpc"
)

// JSON-RPC method handlers

// handleCertificationRequest handles the certification_request method
func (s *Server) handleCertificationRequest(ctx context.Context, params json.RawMessage) (interface{}, *jsonrpc.Error) {
	req, err := s.parseCertificationRequest(params)
	if err != nil {
		return nil, jsonrpc.NewValidationError("Invalid certification request: " + err.Error())
	}

	// Validate required fields
	if req.StateID == nil {
		return nil, jsonrpc.NewValidationError("stateId is required")
	}
	if req.CertificationData.TransactionHash == nil {
		return nil, jsonrpc.NewValidationError("transactionHash is required")
	}

	// Call service
	response, err := s.service.CertificationRequest(ctx, req)
	if err != nil {
		s.logger.WithContext(ctx).Error("Failed to submit certification request", "error", err.Error())
		return nil, jsonrpc.NewError(jsonrpc.InternalErrorCode, "Failed to submit certification request", err.Error())
	}

	return response, nil
}

func (s *Server) parseCertificationRequest(params json.RawMessage) (*api.CertificationRequest, error) {
	var cborBytes api.HexBytes
	if err := json.Unmarshal(params, &cborBytes); err != nil {
		return nil, fmt.Errorf("failed to parse params: %w", err)
	}
	req := &api.CertificationRequest{}
	if err := api.UnmarshalCertificationRequestCBOR(cborBytes, req); err != nil {
		return nil, fmt.Errorf("failed to parse request: %w", err)
	}
	return req, nil
}

// handleGetInclusionProofV2 handles the get_inclusion_proof.v2 method.
//
// v2 requires stateId to be exactly 32 raw bytes with no algorithm prefix.
func (s *Server) handleGetInclusionProofV2(ctx context.Context, params json.RawMessage) (interface{}, *jsonrpc.Error) {
	var req api.GetInclusionProofRequestV2
	// A waitMs member is recognized independently of its value and of the typed fields: every
	// handled validation error of such a request - an invalid or duplicate waitMs, a mistyped
	// stateId or includeStatus included - echoes zero. An invalid waitMs is never a wait: it
	// does not reach the coordinator.
	wait, werr := api.ScanWaitMs(params)
	echo := wait.Present && s.longPoll != nil
	fail := func(e *jsonrpc.Error) *jsonrpc.Error {
		if echo {
			return e.WithWaited(0)
		}
		return e
	}
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, fail(jsonrpc.NewValidationError("Invalid parameters: " + err.Error()))
	}
	if werr != nil {
		return nil, fail(jsonrpc.NewValidationError("Invalid parameters: " + werr.Error()))
	}
	req.WaitMs = wait

	// Validate required fields
	if req.StateID == nil {
		return nil, fail(jsonrpc.NewValidationError("stateId is required"))
	}
	if len(req.StateID) != api.StateTreeKeyLengthBytes {
		return nil, fail(jsonrpc.NewValidationError(fmt.Sprintf(
			"stateId must be exactly %d bytes (v2 wire format), got %d",
			api.StateTreeKeyLengthBytes, len(req.StateID))))
	}
	if echo {
		return s.serveV2Waited(ctx, &req)
	}

	// The hint is read before the proof is built: a state which finalizes in between then
	// returns its proof (included wins), never an "unknown" for a state that has one.
	var hint api.ProofStatus
	if req.IncludeStatus {
		hint = api.ProofStatusUnknown
		if p, ok := s.service.(ProofStatusProvider); ok {
			hint = p.ProofStatusHint(req.StateID)
		}
	}

	// Call service
	response, err := s.service.GetInclusionProofV2(ctx, &req)
	if errors.Is(err, api.ErrProofNotYetAvailable) {
		return nil, jsonrpc.NewDetailedError(jsonrpc.ProofUnavailableCode, "Proof unavailable", "proof_unavailable", "no_finalized_view", true, nil)
	}
	if err != nil {
		s.logger.WithContext(ctx).Error("Failed to get inclusion proof", "error", err.Error())
		return nil, jsonrpc.NewError(jsonrpc.InternalErrorCode, "Failed to get inclusion proof", err.Error())
	}

	if !req.IncludeStatus {
		return response, nil // byte-identical to the result without status support
	}
	status := hint
	included := proofIsIncluded(response)
	if included {
		status = api.ProofStatusIncluded
	}
	metrics.ProofStatusServedTotal.WithLabelValues("get_inclusion_proof.v2", string(status)).Inc()
	out := &api.IncludedProofStatusResponse{Proof: response, Status: status}
	if included {
		out.RecordBlockNumber = s.recordBlockNumber(ctx, req.StateID)
	}
	return out, nil
}

// v2Read is one read attempt of a waited get_inclusion_proof.v2.
type v2Read struct {
	resp     *api.GetInclusionProofResponseV2
	status   api.ProofStatus
	included bool
}

// serveV2Waited serves a v2 request which carried a valid waitMs: {proof, [status], waitedMs}.
// It waits only while the state is known pending and not yet included; unknown, expired,
// included and every error end the wait at once. The hint is read before each proof read.
func (s *Server) serveV2Waited(ctx context.Context, req *api.GetInclusionProofRequestV2) (interface{}, *jsonrpc.Error) {
	eval := func(ctx context.Context) longpoll.Result {
		hint := api.ProofStatusUnknown
		if p, ok := s.service.(ProofStatusProvider); ok {
			hint = p.ProofStatusHint(req.StateID)
		}
		response, err := s.service.GetInclusionProofV2(ctx, req)
		if errors.Is(err, api.ErrProofNotYetAvailable) {
			return longpoll.Result{Err: jsonrpc.NewDetailedError(jsonrpc.ProofUnavailableCode, "Proof unavailable", "proof_unavailable", "no_finalized_view", true, nil)}
		}
		if err != nil {
			s.logger.WithContext(ctx).Error("Failed to get inclusion proof", "error", err.Error())
			return longpoll.Result{Err: jsonrpc.NewError(jsonrpc.InternalErrorCode, "Failed to get inclusion proof", err.Error())}
		}
		status := hint
		included := proofIsIncluded(response)
		if included {
			status = api.ProofStatusIncluded
		}
		return longpoll.Result{Pending: !included && hint == api.ProofStatusPending, Value: v2Read{resp: response, status: status, included: included}}
	}
	res, waitedMs := s.longPoll.Run(ctx, "get_inclusion_proof.v2", req.WaitMs.Value, eval)
	if res.Err != nil {
		return nil, res.Err.WithWaited(waitedMs)
	}
	read := res.Value.(v2Read)
	out := &api.WaitedProofResponse{Proof: read.resp, WaitedMs: waitedMs}
	if req.IncludeStatus {
		st := read.status
		out.Status = &st
		metrics.ProofStatusServedTotal.WithLabelValues("get_inclusion_proof.v2", string(st)).Inc()
	}
	if read.included {
		out.RecordBlockNumber = s.recordBlockNumber(ctx, req.StateID)
	}
	return out, nil
}

// ProofStatusProvider is implemented by services which keep proof status hints.
type ProofStatusProvider interface {
	ProofStatusHint(stateID api.StateID) api.ProofStatus
}

// recordBlockLookupTimeout bounds the record block lookup. The proof paths that are served
// from memory do not touch the database otherwise, so a slow one must not hold their answer.
var recordBlockLookupTimeout = time.Second

// RecordBlockProvider is implemented by services which can name the block whose records
// include a state. A nil block with a nil error means the service has no finalized record of it.
type RecordBlockProvider interface {
	RecordBlockNumber(ctx context.Context, stateID api.StateID) (*api.BigInt, error)
}

// recordBlockNumber names the record block of an included state for the object results. It is
// a hint beside a valid proof, so a service that cannot name the block, a failed or timed-out
// lookup and a state without a finalized record all leave it out rather than fail the request.
// Called once per answer, after the proof read, never for the bare string result.
func (s *Server) recordBlockNumber(ctx context.Context, stateID api.StateID) *api.BigInt {
	p, ok := s.service.(RecordBlockProvider)
	if !ok {
		return nil
	}
	lookupCtx, cancel := context.WithTimeout(ctx, recordBlockLookupTimeout)
	defer cancel()
	block, err := p.RecordBlockNumber(lookupCtx, stateID)
	if err != nil {
		s.logger.WithContext(ctx).Warn("Could not look up the record block of an included state",
			"stateId", stateID.String(), "error", err.Error())
		return nil
	}
	return block
}

// proofIsIncluded reports whether the response carries an inclusion certificate; the
// empty-proof shape of states which are not (yet) included has none.
func proofIsIncluded(r *api.GetInclusionProofResponseV2) bool {
	return r != nil && r.InclusionProof != nil && len(r.InclusionProof.CertificateBytes) > 0
}

// handleGetNoDeletionProof handles the get_no_deletion_proof method
func (s *Server) handleGetNoDeletionProof(ctx context.Context, params json.RawMessage) (interface{}, *jsonrpc.Error) {
	// Call service
	response, err := s.service.GetNoDeletionProof(ctx)
	if errors.Is(err, api.ErrNotSupported) {
		return nil, jsonrpc.NewError(jsonrpc.MethodNotFoundCode, "get_no_deletion_proof is not supported by this aggregator", nil)
	}
	if err != nil {
		s.logger.WithContext(ctx).Error("Failed to get no-deletion proof", "error", err.Error())
		return nil, jsonrpc.NewError(jsonrpc.InternalErrorCode, "Failed to get no-deletion proof", err.Error())
	}

	return response, nil
}

// handleGetBlockHeight handles the get_block_height method
func (s *Server) handleGetBlockHeight(ctx context.Context, params json.RawMessage) (interface{}, *jsonrpc.Error) {
	// Call service
	response, err := s.service.GetBlockHeight(ctx)
	if err != nil {
		s.logger.WithContext(ctx).Error("Failed to get block height", "error", err.Error())
		return nil, jsonrpc.NewError(jsonrpc.InternalErrorCode, "Failed to get block height", err.Error())
	}

	return response, nil
}

// handleGetBlock handles the get_block method
func (s *Server) handleGetBlock(ctx context.Context, params json.RawMessage) (interface{}, *jsonrpc.Error) {
	var req api.GetBlockRequest
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, jsonrpc.NewValidationError("Invalid parameters: " + err.Error())
	}

	// Call service
	response, err := s.service.GetBlock(ctx, &req)
	if err != nil {
		s.logger.WithContext(ctx).Error("Failed to get block", "error", err.Error())
		return nil, jsonrpc.NewError(jsonrpc.InternalErrorCode, "Failed to get block", err.Error())
	}

	return response, nil
}

// handleGetBlockRecords handles the get_block_records method
func (s *Server) handleGetBlockRecords(ctx context.Context, params json.RawMessage) (interface{}, *jsonrpc.Error) {
	var req api.GetBlockRecords
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, jsonrpc.NewValidationError("Invalid parameters: " + err.Error())
	}

	// Validate required fields
	if req.BlockNumber == nil {
		return nil, jsonrpc.NewValidationError("blockNumber is required")
	}

	// Call service
	response, err := s.service.GetBlockRecords(ctx, &req)
	if err != nil {
		s.logger.WithContext(ctx).Error("Failed to get block records", "error", err.Error())
		return nil, jsonrpc.NewError(jsonrpc.InternalErrorCode, "Failed to get block records", err.Error())
	}

	return response, nil
}

// Parent mode handlers

// handleSubmitShardRoot handles the submit_shard_root method
func (s *Server) handleSubmitShardRoot(ctx context.Context, params json.RawMessage) (interface{}, *jsonrpc.Error) {
	var req api.SubmitShardRootRequest
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, jsonrpc.NewValidationError("Invalid parameters: " + err.Error())
	}

	if req.ShardID <= 1 {
		return nil, jsonrpc.NewValidationError("shard ID must be positive and have at least 2 bits")
	}
	if len(req.RootHash) == 0 {
		return nil, jsonrpc.NewValidationError("rootHash is required")
	}

	response, err := s.service.SubmitShardRoot(ctx, &req)
	if err != nil {
		s.logger.WithContext(ctx).Error("Failed to submit shard root", "error", err.Error())
		return nil, jsonrpc.NewError(jsonrpc.InternalErrorCode, "Failed to submit shard root", err.Error())
	}

	return response, nil
}

// handleGetShardProof handles the get_shard_proof method
func (s *Server) handleGetShardProof(ctx context.Context, params json.RawMessage) (interface{}, *jsonrpc.Error) {
	var req api.GetShardProofRequest
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, jsonrpc.NewValidationError("Invalid parameters: " + err.Error())
	}

	if req.ShardID <= 1 {
		return nil, jsonrpc.NewValidationError("shard ID must be positive and have at least 2 bits")
	}

	response, err := s.service.GetShardProof(ctx, &req)
	if err != nil {
		s.logger.WithContext(ctx).Error("Failed to get shard proof", "error", err.Error())
		return nil, jsonrpc.NewError(jsonrpc.InternalErrorCode, "Failed to get shard proof", err.Error())
	}

	return response, nil
}
