package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/metrics"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/storage/interfaces"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

const (
	defaultStreamName    = "commitments"
	consumerGroup        = "processors"
	cleanupInterval      = 5 * time.Minute
	maxStreamLength      = 1000000                // Keep last 1M messages
	defaultFlushInterval = 100 * time.Millisecond // How often to flush pending items to Redis
	defaultBatchSize     = 5000                   // Max batch size before forcing flush
	defaultAckBatchSize  = 1000                   // Max stream IDs per XACK/XDEL
	defaultDeleteQueue   = 1024                   // Max queued XDEL batches
)

// BatchConfig configures the asynchronous batching behavior
type BatchConfig struct {
	FlushInterval   time.Duration // How often to flush pending items
	MaxBatchSize    int           // Max items before forcing flush
	AckBatchSize    int           // Max items per XACK/XDEL call
	DeleteAfterAck  bool          // Delete stream entries after successful ACK
	CleanupInterval time.Duration // How often to trim the stream
	MaxStreamLength int64         // Maximum stream length before trimming
}

// DefaultBatchConfig returns default batching configuration
func DefaultBatchConfig() *BatchConfig {
	return &BatchConfig{
		FlushInterval:   defaultFlushInterval,
		MaxBatchSize:    defaultBatchSize,
		AckBatchSize:    defaultAckBatchSize,
		DeleteAfterAck:  true,
		CleanupInterval: cleanupInterval,
		MaxStreamLength: maxStreamLength,
	}
}

// pendingCommitment represents a certification request waiting to be batched
type pendingCommitment struct {
	commitment *models.CertificationRequest
	resultChan chan error
}

// CommitmentStorage implements certification request storage using Redis streams with cursor support
type CommitmentStorage struct {
	client      *redis.Client
	streamName  string
	serverID    string
	consumerID  string
	stopChan    chan struct{}
	closed      atomic.Bool
	batchConfig *BatchConfig
	logger      *logger.Logger
	wg          sync.WaitGroup // Tracks background goroutines for graceful shutdown
	deleteQueue chan []string

	// Restart recovery: on startup, exhaust all pending messages before reading new ones
	// This ensures messages stuck in "pending" state (from crashed consumer) are recovered
	// Once all pending are read, switch to new messages permanently
	pendingExhausted       atomic.Bool
	pendingSweepMu         sync.Mutex
	pendingSweepGeneration uint64

	// Batching channels
	pendingChan chan *pendingCommitment
	flushTicker *time.Ticker
}

// NewCommitmentStorage creates a new Redis-based commitment storage instance with custom batching config
func NewCommitmentStorage(client *redis.Client, streamName string, serverID string, batchConfig *BatchConfig, log *logger.Logger) *CommitmentStorage {
	if streamName == "" {
		streamName = defaultStreamName
	}

	cs := &CommitmentStorage{
		client:      client,
		streamName:  streamName,
		serverID:    serverID,
		consumerID:  "processor",
		stopChan:    make(chan struct{}),
		batchConfig: batchConfig,
		logger:      log,
		pendingChan: make(chan *pendingCommitment, batchConfig.MaxBatchSize*2), // Buffer for 2x max batch
		deleteQueue: make(chan []string, defaultDeleteQueue),
		flushTicker: time.NewTicker(batchConfig.FlushInterval),
	}

	return cs
}

// ResetPendingSweep re-enables the pending-entry sweep. A running streamer will
// reclaim entries left unacked while allowing new reads between sweeps.
func (cs *CommitmentStorage) ResetPendingSweep() {
	cs.pendingSweepMu.Lock()
	defer cs.pendingSweepMu.Unlock()
	cs.pendingSweepGeneration++
	cs.pendingExhausted.Store(false)
}

// Initialize creates the consumer group and starts background goroutines
func (cs *CommitmentStorage) Initialize(ctx context.Context) error {
	if err := cs.ensureConsumerGroup(ctx); err != nil {
		return err
	}

	// Start batch processor
	cs.wg.Go(cs.batchProcessor)

	// Start periodic cleanup if interval is configured
	if cs.batchConfig.CleanupInterval > 0 {
		cs.wg.Go(func() {
			cs.periodicCleanup(ctx)
		})
	}
	if cs.batchConfig.DeleteAfterAck {
		cs.wg.Go(func() {
			cs.deleteAckedEntries(ctx)
		})
	}

	return nil
}

// Close gracefully stops the storage and cleanup routines
func (cs *CommitmentStorage) Close(ctx context.Context) error {
	// Prevent double-close
	if !cs.closed.CompareAndSwap(false, true) {
		return nil // Already closed
	}

	cs.flushTicker.Stop()
	close(cs.stopChan)

	// Wait for all background goroutines to finish
	cs.wg.Wait()

	return nil
}

func (cs *CommitmentStorage) ensureConsumerGroup(ctx context.Context) error {
	err := cs.client.XGroupCreateMkStream(ctx, cs.streamName, consumerGroup, "0").Err()
	if err != nil {
		// Ignore "BUSYGROUP" error - group already exists
		if strings.Contains(err.Error(), "BUSYGROUP") {
			return nil
		}
		return fmt.Errorf("failed to create consumer group: %w", err)
	}

	cs.logger.WithContext(ctx).Warn("Redis consumer group recreated",
		"stream", cs.streamName,
		"group", consumerGroup)
	return nil
}

func isNoGroupError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "NOGROUP")
}

// batchProcessor runs in the background and processes pending commitments in batches
func (cs *CommitmentStorage) batchProcessor() {
	var pendingBatch []*pendingCommitment
	var flushTimer <-chan time.Time

	for {
		select {
		case <-cs.stopChan:
			// Flush any remaining items before stopping
			if len(pendingBatch) > 0 {
				cs.flushBatch(pendingBatch)
			}
			return

		case pending := <-cs.pendingChan:
			// If this is the first item in a new batch, start the flush timer
			if len(pendingBatch) == 0 {
				flushTimer = time.After(cs.batchConfig.FlushInterval)
			}

			pendingBatch = append(pendingBatch, pending)

			// Force flush if batch reaches max size
			if len(pendingBatch) >= cs.batchConfig.MaxBatchSize {
				flushTimer = nil // Clear timer
				cs.flushBatch(pendingBatch)
				pendingBatch = nil
			}

		case <-cs.flushTicker.C:
			// Periodic flush (backup mechanism)
			if len(pendingBatch) > 0 {
				flushTimer = nil // Clear timer
				cs.flushBatch(pendingBatch)
				pendingBatch = nil
			}

		case <-flushTimer:
			// Flush when the batch timer expires
			if len(pendingBatch) > 0 {
				flushTimer = nil
				cs.flushBatch(pendingBatch)
				pendingBatch = nil
			}
		}
	}
}

// flushBatch sends a batch of commitments to Redis using pipeline
func (cs *CommitmentStorage) flushBatch(batch []*pendingCommitment) {
	if len(batch) == 0 {
		return
	}

	commitments := make([]*models.CertificationRequest, len(batch))
	for i, pending := range batch {
		commitments[i] = pending.commitment
	}

	// Use StoreBatch to send all at once
	// Use background context since this is called from a goroutine that manages its own lifecycle
	// Individual Store() calls can still be cancelled via their own context
	err := cs.storeBatchSync(context.Background(), commitments)

	// Send results back to all waiting goroutines
	for _, pending := range batch {
		pending.resultChan <- err
		close(pending.resultChan)
	}
}

// storeBatchSync is the synchronous version of StoreBatch (internal use)
func (cs *CommitmentStorage) storeBatchSync(ctx context.Context, commitments []*models.CertificationRequest) error {
	if len(commitments) == 0 {
		return nil
	}

	// Serialize all commitments first
	serializedCommitments := make([]string, len(commitments))
	for i, commitment := range commitments {
		commitmentJSON, err := json.Marshal(commitment)
		if err != nil {
			return fmt.Errorf("failed to serialize commitment %d: %w", i, err)
		}
		serializedCommitments[i] = string(commitmentJSON)
	}

	// Use pipeline to batch all operations
	pipe := cs.client.Pipeline()

	// Add all to stream using pipeline
	for i, commitment := range commitments {
		pipe.XAdd(ctx, &redis.XAddArgs{
			Stream: cs.streamName,
			Values: map[string]interface{}{
				"stateId": commitment.StateID.String(),
				"data":    serializedCommitments[i],
			},
		})
	}

	// Execute all operations at once
	results, err := pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("failed to execute batch operations: %w", err)
	}

	// Check if any operations failed
	for i, result := range results {
		if result.Err() != nil {
			return fmt.Errorf("batch operation %d failed: %w", i, result.Err())
		}
	}

	return nil
}

// Store stores a new commitment using asynchronous batching
func (cs *CommitmentStorage) Store(ctx context.Context, commitment *models.CertificationRequest) error {
	// Create pending commitment with result channel
	pending := &pendingCommitment{
		commitment: commitment,
		resultChan: make(chan error, 1),
	}

	// Send to batch processor
	select {
	case cs.pendingChan <- pending:
		// Successfully queued, wait for result
		select {
		case err := <-pending.resultChan:
			return err
		case <-ctx.Done():
			// the batch writer owns the request now and may still queue it
			return fmt.Errorf("%w: %w", interfaces.ErrStoreInFlight, ctx.Err())
		}
	case <-ctx.Done():
		return ctx.Err()
	}
}

// StoreBatch stores multiple commitments using Redis pipelining for high throughput
func (cs *CommitmentStorage) StoreBatch(ctx context.Context, commitments []*models.CertificationRequest) error {
	if len(commitments) == 0 {
		return nil
	}

	// Serialize all commitments first
	serializedCommitments := make([]string, len(commitments))
	for i, commitment := range commitments {
		commitmentJSON, err := json.Marshal(commitment)
		if err != nil {
			return fmt.Errorf("failed to serialize commitment %d: %w", i, err)
		}
		serializedCommitments[i] = string(commitmentJSON)
	}

	// Use pipeline to batch all operations
	pipe := cs.client.Pipeline()

	// Add all to stream using pipeline
	for i, commitment := range commitments {
		pipe.XAdd(ctx, &redis.XAddArgs{
			Stream: cs.streamName,
			Values: map[string]interface{}{
				"stateId": commitment.StateID.String(),
				"data":    serializedCommitments[i],
			},
		})
	}

	// Execute all operations at once
	results, err := pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("failed to execute batch operations: %w", err)
	}

	// Check if any operations failed
	for i, result := range results {
		if result.Err() != nil {
			return fmt.Errorf("batch operation %d failed: %w", i, result.Err())
		}
	}

	return nil
}

// GetByStateID is not implemented for Redis - use GetAllPending and filter instead
func (cs *CommitmentStorage) GetByStateID(ctx context.Context, stateID api.StateID) (*models.CertificationRequest, error) {
	return nil, fmt.Errorf("GetByStateID not implemented for Redis")
}

// GetAllPending retrieves all pending (unacknowledged) commitments from the stream.
// Used for crash recovery to get commitments that weren't processed.
func (cs *CommitmentStorage) GetAllPending(ctx context.Context) ([]*models.CertificationRequest, error) {
	var commitments []*models.CertificationRequest
	const batchSize = 1000
	startID := "-"

	for {
		// Get pending message IDs from the consumer group
		pendingEntries, err := cs.client.XPendingExt(ctx, &redis.XPendingExtArgs{
			Stream: cs.streamName,
			Group:  consumerGroup,
			Start:  startID,
			End:    "+",
			Count:  batchSize,
		}).Result()
		if err != nil {
			if errors.Is(err, redis.Nil) || isNoGroupError(err) {
				return commitments, nil
			}
			return nil, fmt.Errorf("failed to get pending entries: %w", err)
		}

		if len(pendingEntries) == 0 {
			break
		}

		// Collect message IDs
		messageIDs := make([]string, len(pendingEntries))
		for i, entry := range pendingEntries {
			messageIDs[i] = entry.ID
		}

		// Fetch the actual messages by their IDs
		for _, msgID := range messageIDs {
			messages, err := cs.client.XRange(ctx, cs.streamName, msgID, msgID).Result()
			if err != nil {
				return nil, fmt.Errorf("failed to fetch message %s: %w", msgID, err)
			}
			if len(messages) == 0 {
				continue // Message was trimmed from stream
			}

			commitment, err := cs.parseCommitment(messages[0])
			if err != nil {
				return nil, fmt.Errorf("failed to parse commitment: %w", err)
			}
			commitment.StreamID = messages[0].ID
			commitments = append(commitments, commitment)
		}

		// Move to next batch
		if len(pendingEntries) < batchSize {
			break
		}
		startID = "(" + pendingEntries[len(pendingEntries)-1].ID
	}

	return commitments, nil
}

// GetByStateIDs retrieves certification requests matching the given state IDs.
// Streams through data in batches to avoid loading everything into memory.
func (cs *CommitmentStorage) GetByStateIDs(ctx context.Context, stateIDs []api.StateID) (map[string]*models.CertificationRequest, error) {
	if len(stateIDs) == 0 {
		return make(map[string]*models.CertificationRequest), nil
	}

	// Build lookup set
	needed := make(map[string]bool, len(stateIDs))
	for _, stateID := range stateIDs {
		needed[stateID.String()] = true
	}

	result := make(map[string]*models.CertificationRequest, len(stateIDs))
	lastID := "0"
	const batchSize = 10000

	for {
		messages, err := cs.client.XRangeN(ctx, cs.streamName, lastID, "+", batchSize).Result()
		if err != nil {
			return nil, fmt.Errorf("failed to read Redis stream: %w", err)
		}

		if len(messages) == 0 {
			break
		}

		for _, msg := range messages {
			lastID = "(" + msg.ID

			commitment, err := cs.parseCommitment(msg)
			if err != nil {
				continue // Skip malformed messages
			}

			stateIDStr := commitment.StateID.String()
			if needed[stateIDStr] {
				commitment.StreamID = msg.ID
				result[stateIDStr] = commitment

				// Early exit if we found all
				if len(result) == len(needed) {
					return result, nil
				}
			}
		}

		if len(messages) < batchSize {
			break
		}
	}

	return result, nil
}

// GetUnprocessedBatch is not implemented for Redis - use StreamCertificationRequests instead
func (cs *CommitmentStorage) GetUnprocessedBatch(ctx context.Context, limit int) ([]*models.CertificationRequest, error) {
	return nil, fmt.Errorf("GetUnprocessedBatch not implemented for Redis - use StreamCertificationRequests")
}

// GetUnprocessedBatchWithCursor is not implemented for Redis - use StreamCertificationRequests instead
func (cs *CommitmentStorage) GetUnprocessedBatchWithCursor(ctx context.Context, lastID string, limit int) ([]*models.CertificationRequest, string, error) {
	return nil, "", fmt.Errorf("GetUnprocessedBatchWithCursor not implemented for Redis - use StreamCertificationRequests")
}

// MarkProcessed acknowledges commitments using their Redis stream IDs.
func (cs *CommitmentStorage) MarkProcessed(ctx context.Context, entries []interfaces.CertificationRequestAck) error {
	streamIDs := make([]string, len(entries))
	for i, entry := range entries {
		if entry.StreamID == "" {
			return fmt.Errorf("missing stream ID for stateID %s", entry.StateID.String())
		}
		streamIDs[i] = entry.StreamID
	}
	_, err := cs.acknowledge(ctx, streamIDs)
	return err
}

// Discard retires the exact stream entries for terminally rejected requests.
func (cs *CommitmentStorage) Discard(ctx context.Context, requests []*models.CertificationRequest) ([]*models.CertificationRequest, error) {
	streamIDs := make([]string, len(requests))
	for i, request := range requests {
		if request.StreamID == "" {
			return nil, fmt.Errorf("missing stream ID for stateID %s", request.StateID.String())
		}
		streamIDs[i] = request.StreamID
	}
	confirmed, err := cs.acknowledge(ctx, streamIDs)
	return requests[:confirmed], err
}

// acknowledge returns the length of the prefix covered by successful XACKs.
// A repeated ID may already be out of the pending list, so count IDs, not the Redis reply.
func (cs *CommitmentStorage) acknowledge(ctx context.Context, streamIDs []string) (int, error) {
	if len(streamIDs) == 0 {
		return 0, nil
	}
	startTime := time.Now()

	ackBatchSize := cs.batchConfig.AckBatchSize
	if ackBatchSize <= 0 {
		ackBatchSize = defaultAckBatchSize
	}

	for start := 0; start < len(streamIDs); start += ackBatchSize {
		end := start + ackBatchSize
		if end > len(streamIDs) {
			end = len(streamIDs)
		}

		batch := streamIDs[start:end]
		ackStart := time.Now()
		if err := cs.client.XAck(ctx, cs.streamName, consumerGroup, batch...).Err(); err != nil {
			return start, fmt.Errorf("failed to acknowledge entries by stream ID: %w", err)
		}
		ackDuration := time.Since(ackStart)
		metrics.RedisCommitmentQueueOperationDuration.WithLabelValues("xack").Observe(ackDuration.Seconds())
		if ackDuration > 100*time.Millisecond && cs.logger != nil {
			cs.logger.WithContext(ctx).Warn("Redis XACK slow",
				"stream", cs.streamName,
				"count", len(batch),
				"duration", ackDuration.String())
		}
		if cs.batchConfig.DeleteAfterAck {
			cs.enqueueDeleteAckedEntries(ctx, batch)
		}
	}

	duration := time.Since(startTime)
	metrics.RedisCommitmentQueueOperationDuration.WithLabelValues("mark_processed").Observe(duration.Seconds())

	return len(streamIDs), nil
}

func (cs *CommitmentStorage) enqueueDeleteAckedEntries(ctx context.Context, streamIDs []string) {
	batch := append([]string(nil), streamIDs...)
	select {
	case cs.deleteQueue <- batch:
	case <-cs.stopChan:
		if cs.logger != nil {
			cs.logger.WithContext(ctx).Warn("Skipping acknowledged Redis stream entry deletion because storage is closing",
				"stream", cs.streamName,
				"count", len(batch))
		}
	default:
		if cs.logger != nil {
			cs.logger.WithContext(ctx).Warn("Skipping acknowledged Redis stream entry deletion because delete queue is full",
				"stream", cs.streamName,
				"count", len(batch),
				"queueCapacity", cap(cs.deleteQueue))
		}
	}
}

func (cs *CommitmentStorage) deleteAckedEntries(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-cs.stopChan:
			return
		case batch := <-cs.deleteQueue:
			deleteStart := time.Now()
			err := cs.client.XDel(ctx, cs.streamName, batch...).Err()
			deleteDuration := time.Since(deleteStart)
			metrics.RedisCommitmentQueueOperationDuration.WithLabelValues("xdel").Observe(deleteDuration.Seconds())
			if err != nil && cs.logger != nil {
				cs.logger.WithContext(ctx).Warn("Failed to delete acknowledged Redis stream entries",
					"stream", cs.streamName,
					"count", len(batch),
					"error", err.Error())
				continue
			}
			if deleteDuration > 100*time.Millisecond && cs.logger != nil {
				cs.logger.WithContext(ctx).Warn("Redis XDEL slow",
					"stream", cs.streamName,
					"count", len(batch),
					"deleteQueueDepth", len(cs.deleteQueue),
					"duration", deleteDuration.String())
			}
		}
	}
}

// Delete removes processed commitments (not typically needed with streams)
func (cs *CommitmentStorage) Delete(ctx context.Context, stateIDs []api.StateID) error {
	// In Redis streams, we typically don't delete individual messages
	// The periodic cleanup handles old messages
	return nil
}

// Cleanup removes all data for this storage instance (useful for testing)
func (cs *CommitmentStorage) Cleanup(ctx context.Context) error {
	// Delete the stream entirely
	err := cs.client.Del(ctx, cs.streamName).Err()
	if err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("failed to delete stream: %w", err)
	}

	// Delete the consumer group (will be recreated on next Initialize)
	err = cs.client.XGroupDestroy(ctx, cs.streamName, consumerGroup).Err()
	if err != nil && !errors.Is(err, redis.Nil) {
		// Ignore "NOGROUP" error - group doesn't exist
		if !strings.Contains(err.Error(), "NOGROUP") {
			return fmt.Errorf("failed to destroy consumer group: %w", err)
		}
	}

	return nil
}

// Count returns the total number of commitments in the stream
func (cs *CommitmentStorage) Count(ctx context.Context) (int64, error) {
	info := cs.client.XInfoStream(ctx, cs.streamName)
	if err := info.Err(); err != nil {
		if errors.Is(err, redis.Nil) {
			return 0, nil
		}
		return 0, fmt.Errorf("failed to get stream info: %w", err)
	}
	return info.Val().Length, nil
}

// CountUnprocessed returns the total unprocessed commitments for the consumer group.
// It includes:
// - pending: delivered but not ACKed entries (XPENDING)
// - lag: undelivered entries still waiting in the stream for this group (XINFO GROUPS)
func (cs *CommitmentStorage) CountUnprocessed(ctx context.Context) (int64, error) {
	// Pending entries (already delivered to the group, still unacked).
	pendingInfo := cs.client.XPending(ctx, cs.streamName, consumerGroup)
	if err := pendingInfo.Err(); err != nil {
		if errors.Is(err, redis.Nil) {
			return 0, nil
		}
		if isNoGroupError(err) {
			if ensureErr := cs.ensureConsumerGroup(ctx); ensureErr != nil {
				return 0, fmt.Errorf("failed to ensure consumer group: %w", ensureErr)
			}
			pendingInfo = cs.client.XPending(ctx, cs.streamName, consumerGroup)
			if err := pendingInfo.Err(); err != nil {
				if errors.Is(err, redis.Nil) {
					return 0, nil
				}
				return 0, fmt.Errorf("failed to get pending count after recreating group: %w", err)
			}
		} else {
			return 0, fmt.Errorf("failed to get pending count: %w", err)
		}
	}

	pending := pendingInfo.Val()
	backlog := pending.Count

	// Add stream lag (not yet delivered to this consumer group) so we report full unprocessed backlog.
	groups, err := cs.client.XInfoGroups(ctx, cs.streamName).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return backlog, nil
		}
		if isNoGroupError(err) {
			if ensureErr := cs.ensureConsumerGroup(ctx); ensureErr != nil {
				return 0, fmt.Errorf("failed to ensure consumer group: %w", ensureErr)
			}
			groups, err = cs.client.XInfoGroups(ctx, cs.streamName).Result()
			if err != nil {
				if errors.Is(err, redis.Nil) {
					return backlog, nil
				}
				return 0, fmt.Errorf("failed to get consumer group info after recreating group: %w", err)
			}
		} else {
			return 0, fmt.Errorf("failed to get consumer group info: %w", err)
		}
	}

	for _, group := range groups {
		if group.Name != consumerGroup {
			continue
		}
		// Redis returns -1 when lag cannot be determined; treat as unknown (0 additional backlog).
		if group.Lag > 0 {
			backlog += group.Lag
		}
		break
	}

	return backlog, nil
}

// parseCommitment parses a Redis stream message into a CertificationData
func (cs *CommitmentStorage) parseCommitment(message redis.XMessage) (*models.CertificationRequest, error) {
	dataStr, exists := message.Values["data"]
	if !exists {
		return nil, fmt.Errorf("data field not found in message")
	}

	var commitment models.CertificationRequest
	if err := json.Unmarshal([]byte(dataStr.(string)), &commitment); err != nil {
		return nil, fmt.Errorf("failed to unmarshal commitment: %w", err)
	}

	return &commitment, nil
}

// periodicCleanup runs periodic maintenance on the stream
func (cs *CommitmentStorage) periodicCleanup(ctx context.Context) {
	ticker := time.NewTicker(cs.batchConfig.CleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			cs.trimStream(ctx)
		case <-cs.stopChan:
			return
		case <-ctx.Done():
			return
		}
	}
}

// trimStream removes only acknowledged entries by trimming up to the oldest pending ID
// (or last-delivered ID if no pending), so unprocessed messages are preserved.
func (cs *CommitmentStorage) trimStream(ctx context.Context) {
	trimStart := time.Now()
	defer func() {
		duration := time.Since(trimStart)
		metrics.RedisCommitmentQueueOperationDuration.WithLabelValues("xtrim_check").Observe(duration.Seconds())
		if duration > 100*time.Millisecond && cs.logger != nil {
			cs.logger.WithContext(ctx).Warn("Redis trim check slow",
				"stream", cs.streamName,
				"duration", duration.String())
		}
	}()

	// Get current count before trimming
	countBefore, _ := cs.Count(ctx)

	if countBefore <= cs.batchConfig.MaxStreamLength {
		return
	}

	pendingInfo := cs.client.XPending(ctx, cs.streamName, consumerGroup)
	if err := pendingInfo.Err(); err != nil {
		if !isNoGroupError(err) {
			cs.logger.WithContext(ctx).Warn("Failed to get pending info for trim", "error", err.Error())
			return
		}
		if ensureErr := cs.ensureConsumerGroup(ctx); ensureErr != nil {
			cs.logger.WithContext(ctx).Warn("Failed to ensure consumer group for trim", "error", ensureErr.Error())
			return
		}
		pendingInfo = cs.client.XPending(ctx, cs.streamName, consumerGroup)
		if err := pendingInfo.Err(); err != nil {
			cs.logger.WithContext(ctx).Warn("Failed to get pending info for trim after group creation", "error", err.Error())
			return
		}
	}

	pending := pendingInfo.Val()
	minID := ""
	if pending.Count > 0 {
		minID = pending.Lower
	} else {
		groups, err := cs.client.XInfoGroups(ctx, cs.streamName).Result()
		if err != nil {
			cs.logger.WithContext(ctx).Warn("Failed to get consumer group info for trim", "error", err.Error())
			return
		}
		for _, group := range groups {
			if group.Name == consumerGroup {
				minID = group.LastDeliveredID
				break
			}
		}
	}

	if minID == "" || minID == "0-0" {
		return
	}

	trimmed, err := cs.client.XTrimMinID(ctx, cs.streamName, minID).Result()
	metrics.RedisCommitmentQueueOperationDuration.WithLabelValues("xtrim").Observe(time.Since(trimStart).Seconds())
	if err != nil {
		cs.logger.WithContext(ctx).Warn("Failed to trim stream by min ID", "error", err.Error())
		return
	}

	if trimmed > 0 {
		countAfter := countBefore - trimmed
		cs.logger.WithContext(ctx).Info("Redis stream trimmed",
			"stream", cs.streamName,
			"trimmed", trimmed,
			"before", countBefore,
			"after", countAfter,
			"maxLength", cs.batchConfig.MaxStreamLength,
			"minID", minID)
	}
}

// StreamCertificationRequests continuously streams commitments using blocking Redis reads
// This streams commitments directly to the provided channel as they arrive
func (cs *CommitmentStorage) StreamCertificationRequests(ctx context.Context, commitmentChan chan<- *models.CertificationRequest) error {
	var nextPendingSweep time.Time
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-cs.stopChan:
			return nil
		default:
			if !cs.pendingExhausted.Load() && !time.Now().Before(nextPendingSweep) {
				if err := cs.drainPendingForConsumer(ctx, commitmentChan); err != nil {
					return err
				}
				// Repeated resets during a sweep must leave time for fresh reads.
				nextPendingSweep = time.Now().Add(100 * time.Millisecond)
			}

			streams := cs.client.XReadGroup(ctx, &redis.XReadGroupArgs{
				Group:    consumerGroup,
				Consumer: cs.consumerID,
				Streams:  []string{cs.streamName, ">"}, // ">" = new messages only
				Count:    1000,
				Block:    100 * time.Millisecond,
			})

			if err := streams.Err(); err != nil {
				if errors.Is(err, redis.Nil) {
					// No new messages, continue (shouldn't happen with block=0, but just in case)
					continue
				}
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return err // Context cancelled, exit gracefully
				}
				if isNoGroupError(err) {
					if ensureErr := cs.ensureConsumerGroup(ctx); ensureErr != nil {
						return fmt.Errorf("failed to ensure consumer group: %w", ensureErr)
					}
					continue
				}
				return fmt.Errorf("failed to read from stream: %w", err)
			}

			// Process messages and stream them to the channel
			for _, stream := range streams.Val() {
				for _, message := range stream.Messages {
					commitment, err := cs.parseCommitment(message)
					if err != nil {
						// Skip malformed messages and continue processing
						continue
					}
					if commitment == nil {
						continue
					}

					// Attach stream ID for precise acknowledgement support
					commitment.StreamID = message.ID

					// Stream commitment directly to channel
					select {
					case commitmentChan <- commitment:
					case <-ctx.Done():
						return ctx.Err()
					case <-cs.stopChan:
						return nil
					}
				}
			}
		}
	}
}

// drainPendingForConsumer walks the consumer's PEL with an advancing cursor
// and pushes each pending entry to commitmentChan exactly once, then sets
// pendingExhausted so the caller switches to new-messages mode.
func (cs *CommitmentStorage) drainPendingForConsumer(ctx context.Context, commitmentChan chan<- *models.CertificationRequest) error {
	cs.pendingSweepMu.Lock()
	sweepGeneration := cs.pendingSweepGeneration
	cs.pendingSweepMu.Unlock()

	nextPendingID := "0"
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-cs.stopChan:
			return nil
		default:
		}

		pendingRes := cs.client.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    consumerGroup,
			Consumer: cs.consumerID,
			Streams:  []string{cs.streamName, nextPendingID},
			Count:    1000,
			Block:    0,
		})
		if err := pendingRes.Err(); err != nil {
			if errors.Is(err, redis.Nil) {
				break
			}
			if isNoGroupError(err) {
				if ensureErr := cs.ensureConsumerGroup(ctx); ensureErr != nil {
					return fmt.Errorf("failed to ensure consumer group: %w", ensureErr)
				}
				continue
			}
			return fmt.Errorf("failed to read pending: %w", err)
		}

		vals := pendingRes.Val()
		if len(vals) == 0 || len(vals[0].Messages) == 0 {
			break
		}

		for _, message := range vals[0].Messages {
			// Advance the cursor for every message so a bad entry can't stall the sweep.
			nextPendingID = message.ID

			commitment, err := cs.parseCommitment(message)
			if err != nil || commitment == nil {
				continue
			}
			commitment.StreamID = message.ID

			select {
			case commitmentChan <- commitment:
			case <-ctx.Done():
				return ctx.Err()
			case <-cs.stopChan:
				return nil
			}
		}
	}

	cs.pendingSweepMu.Lock()
	if cs.pendingSweepGeneration == sweepGeneration {
		cs.pendingExhausted.Store(true)
	}
	cs.pendingSweepMu.Unlock()
	return nil
}
