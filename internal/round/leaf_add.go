package round

import (
	"context"
	"errors"
	"fmt"

	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/metrics"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	smtbackend "github.com/unicitynetwork/aggregator-go/internal/smt/backend"
	"github.com/unicitynetwork/aggregator-go/internal/storage/interfaces"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// ErrRequestExpired reports a request whose timeout the round's reference time
// has already reached.
var ErrRequestExpired = errors.New("certification request expired")

// commitmentExpired reports whether the request may still be inserted in a
// round with this reference time. The timeout is exclusive.
func commitmentExpired(commitment *models.CertificationRequest, referenceTime uint64) bool {
	deadline := commitment.EffectiveTimeout
	if deadline == 0 {
		// A record recovered from before the effective timeout was assigned falls
		// back to the requester's own deadline, when the request carried one.
		if commitment.CertificationData.ExpiresAt == nil {
			return false
		}
		deadline = *commitment.CertificationData.ExpiresAt
	}
	return referenceTime >= deadline
}

// materializeCommitmentLeaf materialises a commitment's SMT leaf under the
// round's pinned reference time. It WRITES commitment.ReferenceTime, so the
// record and the served proof report the value the leaf was actually built
// from; the name says materialize rather than build because of that write.
// models.CertificationRequest.LeafValue is the pure counterpart.
func materializeCommitmentLeaf(commitment *models.CertificationRequest, referenceTime uint64) (smtbackend.LeafInput, error) {
	if commitmentExpired(commitment, referenceTime) {
		return smtbackend.LeafInput{}, ErrRequestExpired
	}
	key, err := commitment.StateID.GetTreeKey()
	if err != nil {
		return smtbackend.LeafInput{}, err
	}
	leafValue, err := commitment.LeafValue(referenceTime)
	if err != nil {
		return smtbackend.LeafInput{}, err
	}
	commitment.ReferenceTime = referenceTime
	return smtbackend.LeafInput{
		Key:   append([]byte(nil), key...),
		Value: append([]byte(nil), leafValue...),
	}, nil
}

type commitmentDrop struct {
	request *models.CertificationRequest
	reason  smtbackend.RejectReason
	expired bool
}

func (d commitmentDrop) terminal() bool {
	switch d.reason {
	case smtbackend.RejectWrongShard, smtbackend.RejectInvalidKey, smtbackend.RejectInvalidValue:
		return true
	default:
		return d.expired
	}
}

func addCommitmentLeaves(
	ctx context.Context,
	log *logger.Logger,
	snapshot smtbackend.Snapshot,
	leaves []smtbackend.LeafInput,
	commitments []*models.CertificationRequest,
) ([]*models.CertificationRequest, []smtbackend.LeafInput, []commitmentDrop, error) {
	result, err := snapshot.AddLeavesClassified(ctx, leaves)
	if err != nil {
		return nil, nil, nil, err
	}
	metrics.SMTBatchMaterializedNodes.Observe(float64(result.Stats.MaterializedNodes))
	metrics.SMTBatchNodeReads.Observe(float64(result.Stats.NodeReads))
	metrics.SMTBatchOverlayEntries.Observe(float64(result.Stats.OverlayEntries))
	metrics.SMTBatchOverlayBytes.Observe(float64(result.Stats.OverlayBytes))

	addedCommitments := make([]*models.CertificationRequest, 0, len(result.AcceptedIndexes))
	addedLeaves := make([]smtbackend.LeafInput, 0, len(result.AcceptedIndexes))
	for _, idx := range result.AcceptedIndexes {
		if idx < 0 || idx >= len(commitments) || idx >= len(leaves) {
			return nil, nil, nil, fmt.Errorf("SMT backend returned invalid accepted leaf index %d", idx)
		}
		addedCommitments = append(addedCommitments, commitments[idx])
		addedLeaves = append(addedLeaves, leaves[idx])
	}

	dropped := make([]commitmentDrop, 0, len(result.DuplicateIndexes)+len(result.Rejected))
	for _, idx := range result.DuplicateIndexes {
		if idx < 0 || idx >= len(commitments) {
			return nil, nil, nil, fmt.Errorf("SMT backend returned invalid duplicate leaf index %d", idx)
		}
		metrics.CommitmentsDroppedDuplicate.Inc()
		dropped = append(dropped, commitmentDrop{request: commitments[idx]})
	}
	for _, rejected := range result.Rejected {
		errText := "<nil>"
		if rejected.Err != nil {
			errText = rejected.Err.Error()
		}
		if rejected.Index < 0 || rejected.Index >= len(commitments) {
			return nil, nil, nil, fmt.Errorf("SMT backend returned invalid rejected leaf index %d", rejected.Index)
		}
		log.WithContext(ctx).Warn("Rejected commitment leaf",
			"stateID", commitments[rejected.Index].StateID.String(),
			"reason", string(rejected.Reason),
			"error", errText)
		metrics.CommitmentsDroppedRejected.Inc()
		dropped = append(dropped, commitmentDrop{request: commitments[rejected.Index], reason: rejected.Reason})
	}

	return addedCommitments, addedLeaves, dropped, nil
}

// resolveDroppedCommitments keeps conflicts with speculative leaves pending.
// A duplicate or leaf modification alone says nothing about block finality.
func (rm *RoundManager) resolveDroppedCommitments(ctx context.Context, drops []commitmentDrop) {
	if len(drops) == 0 {
		return
	}
	var terminal []*models.CertificationRequest
	var expirations map[*models.CertificationRequest]bool
	var conflicts []interfaces.CertificationRequestAck
	var stateIDs []string
	seen := make(map[string]bool)
	rm.proofCacheMu.Lock()
	for _, drop := range drops {
		request := drop.request
		stateID := request.StateID.String()
		if _, inRound := rm.proofPending[stateID]; inRound {
			// Mongo has one row per state. Redis can have several distinct
			// entries, including deliveries of the same stream ID.
			if request.StreamID != "" {
				rm.rememberPendingStreamID(stateID, request.StreamID)
			}
			continue
		}
		if drop.terminal() {
			terminal = append(terminal, request)
			if drop.expired {
				if expirations == nil {
					expirations = make(map[*models.CertificationRequest]bool)
				}
				expirations[request] = true
			}
			continue
		}
		conflicts = append(conflicts, interfaces.CertificationRequestAck{StateID: request.StateID, StreamID: request.StreamID})
		if !seen[stateID] {
			stateIDs = append(stateIDs, stateID)
			seen[stateID] = true
		}
	}
	rm.proofCacheMu.Unlock()

	if len(terminal) > 0 {
		retired := terminal
		if rm.commitmentQueue != nil {
			var err error
			retired, err = rm.commitmentQueue.Discard(ctx, terminal)
			if err != nil {
				rm.logger.WithContext(ctx).Warn("Failed to discard terminal commitments", "error", err.Error())
				rm.signalRedisPendingSweepReset()
			}
		}
		for _, request := range retired {
			rm.statusTracker.ResolveDiscard(request.StateID, commitmentDeadline(request), expirations[request])
		}
	}
	if len(conflicts) == 0 || rm.commitmentQueue == nil {
		return
	}
	finalized, err := rm.storage.AggregatorRecordStorage().GetExistingStateIDs(ctx, stateIDs)
	if err != nil {
		rm.logger.WithContext(ctx).Warn("Failed to check dropped commitments for finalized records", "error", err.Error())
		rm.signalRedisPendingSweepReset()
		return
	}
	acks := conflicts[:0]
	for _, conflict := range conflicts {
		if finalized[conflict.StateID.String()] {
			acks = append(acks, conflict)
		}
	}
	rm.clearStaleAdmissionMarks(acks)
	rm.ackFinalizedCommitments(ctx, acks)
	if len(acks) < len(conflicts) {
		rm.signalRedisPendingSweepReset()
	}
}

// rememberPendingStreamID keeps duplicate Redis deliveries until the original
// state finalizes. The caller holds proofCacheMu.
func (rm *RoundManager) rememberPendingStreamID(stateID string, streamID string) {
	if rm.pendingStreamIDs == nil {
		rm.pendingStreamIDs = make(map[string]map[string]struct{})
	}
	if rm.pendingStreamIDs[stateID] == nil {
		rm.pendingStreamIDs[stateID] = make(map[string]struct{})
	}
	rm.pendingStreamIDs[stateID][streamID] = struct{}{}
}

func (rm *RoundManager) takeFinalizedStreamAcks(stateIDs []api.StateID, acks []interfaces.CertificationRequestAck) []interfaces.CertificationRequestAck {
	rm.proofCacheMu.Lock()
	defer rm.proofCacheMu.Unlock()
	for _, stateID := range stateIDs {
		key := stateID.String()
		for streamID := range rm.pendingStreamIDs[key] {
			acks = append(acks, interfaces.CertificationRequestAck{StateID: stateID, StreamID: streamID})
		}
		delete(rm.pendingStreamIDs, key)
	}
	return acks
}

func (rm *RoundManager) ackFinalizedCommitments(ctx context.Context, acks []interfaces.CertificationRequestAck) {
	if len(acks) == 0 || rm.commitmentQueue == nil {
		return
	}
	if err := rm.commitmentQueue.MarkProcessed(ctx, acks); err != nil {
		rm.logger.WithContext(ctx).Warn("Failed to mark finalized commitments as processed", "error", err.Error())
		rm.signalRedisPendingSweepReset()
	}
}
