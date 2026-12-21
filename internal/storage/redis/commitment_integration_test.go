package redis

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/testcontainers/testcontainers-go"

	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/storage/interfaces"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// RedisTestSuite defines the test suite with shared Redis container
type RedisTestSuite struct {
	suite.Suite
	ctx       context.Context
	client    *redis.Client
	container testcontainers.Container
	storage   *CommitmentStorage
}

// SetupSuite runs once before all tests - creates shared Redis container
func (suite *RedisTestSuite) SetupSuite() {
	suite.ctx = context.Background()

	container, _ := CreateTestRedisContainer(suite.ctx, suite.T())
	suite.container = container
	suite.client = CreateRedisClient(suite.ctx, container, suite.T())

	// Clean database once at the start
	err := suite.client.FlushDB(suite.ctx).Err()
	require.NoError(suite.T(), err)
}

// TearDownSuite runs once after all tests - terminates container
func (suite *RedisTestSuite) TearDownSuite() {
	if suite.client != nil {
		suite.client.Close()
	}
	if suite.container != nil {
		suite.container.Terminate(suite.ctx)
	}
}

// SetupTest runs before each test - creates fresh storage
func (suite *RedisTestSuite) SetupTest() {
	// Create new storage for this test
	log, _ := logger.New("info", "text", "stdout", false)
	suite.storage = NewCommitmentStorage(suite.client, "commitments", "test-server", DefaultBatchConfig(), log)
	require.NoError(suite.T(), suite.storage.Initialize(suite.ctx))
}

// TearDownTest runs after each test - cleans up storage and Redis state
func (suite *RedisTestSuite) TearDownTest() {
	if suite.storage != nil {
		suite.storage.Close(suite.ctx)
		// Use Cleanup to remove stream and consumer group
		suite.storage.Cleanup(suite.ctx)
	}
}

// TestRedisTestSuite runs the test suite
func TestRedisTestSuite(t *testing.T) {
	suite.Run(t, new(RedisTestSuite))
}

// Test 1: Basic Pipeline (Store -> Stream -> MarkProcessed)
func (suite *RedisTestSuite) TestCommitmentPipeline_BasicFlow() {
	ctx := suite.ctx

	// Store commitments
	commitments := []*models.CertificationRequest{
		createTestCommitment(),
		createTestCommitment(),
		createTestCommitment(),
	}

	for _, c := range commitments {
		err := suite.storage.Store(ctx, c)
		require.NoError(suite.T(), err)
	}

	// Wait for async batch flush
	time.Sleep(150 * time.Millisecond)

	// Stream commitments
	commitmentChan := make(chan *models.CertificationRequest, 10)
	streamCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	go func() {
		_ = suite.storage.StreamCertificationRequests(streamCtx, commitmentChan)
	}()

	// Collect streamed commitments
	var streamed []*models.CertificationRequest
	timeout := time.After(1 * time.Second)
CollectLoop:
	for {
		select {
		case c := <-commitmentChan:
			streamed = append(streamed, c)
			if len(streamed) == len(commitments) {
				break CollectLoop
			}
		case <-timeout:
			break CollectLoop
		}
	}

	require.Equal(suite.T(), len(commitments), len(streamed), "Should stream all stored commitments")

	// Mark as processed
	acks := make([]interfaces.CertificationRequestAck, len(streamed))
	for i, c := range streamed {
		acks[i] = interfaces.CertificationRequestAck{StateID: c.StateID, StreamID: c.StreamID}
	}

	err := suite.storage.MarkProcessed(ctx, acks)
	require.NoError(suite.T(), err)

	// Verify no pending
	pending, err := suite.storage.CountUnprocessed(ctx)
	require.NoError(suite.T(), err)
	assert.Equal(suite.T(), int64(0), pending)
}

func (suite *RedisTestSuite) TestCommitmentPipeline_MarkProcessedDeletesAckedEntries() {
	ctx := suite.ctx

	commitments := make([]*models.CertificationRequest, 5)
	for i := range commitments {
		commitments[i] = createTestCommitment()
	}
	require.NoError(suite.T(), suite.storage.StoreBatch(ctx, commitments))
	time.Sleep(150 * time.Millisecond)

	commitmentChan := make(chan *models.CertificationRequest, 10)
	streamCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	go func() {
		_ = suite.storage.StreamCertificationRequests(streamCtx, commitmentChan)
	}()

	var streamed []*models.CertificationRequest
	timeout := time.After(1 * time.Second)
CollectLoop:
	for {
		select {
		case c := <-commitmentChan:
			streamed = append(streamed, c)
			if len(streamed) == len(commitments) {
				break CollectLoop
			}
		case <-timeout:
			break CollectLoop
		}
	}
	require.Len(suite.T(), streamed, len(commitments))

	ackEntries := toAckEntries(streamed[:2])
	require.NoError(suite.T(), suite.storage.MarkProcessed(ctx, ackEntries))

	require.Eventually(suite.T(), func() bool {
		count, err := suite.storage.Count(ctx)
		return err == nil && count == 3
	}, time.Second, 10*time.Millisecond)

	for _, c := range streamed[:2] {
		require.Eventually(suite.T(), func() bool {
			entries, err := suite.client.XRange(ctx, suite.storage.streamName, c.StreamID, c.StreamID).Result()
			return err == nil && len(entries) == 0
		}, time.Second, 10*time.Millisecond, "acked entry should be deleted asynchronously")
	}
	for _, c := range streamed[2:] {
		entries, err := suite.client.XRange(ctx, suite.storage.streamName, c.StreamID, c.StreamID).Result()
		require.NoError(suite.T(), err)
		assert.Len(suite.T(), entries, 1, "unacked entry should remain")
	}
}

// Test 2: FIFO Ordering - Verify commitments streamed in exact order stored
func (suite *RedisTestSuite) TestCommitmentPipeline_FIFOOrdering() {

	ctx := suite.ctx

	// Store commitments in specific order using StoreBatch and track their StateIDs
	numCommitments := 100
	expectedOrder := make([]api.StateID, numCommitments)
	commitments := make([]*models.CertificationRequest, numCommitments)

	for i := 0; i < numCommitments; i++ {
		commitment := createTestCommitment()
		expectedOrder[i] = commitment.StateID
		commitments[i] = commitment
	}

	err := suite.storage.StoreBatch(ctx, commitments)
	require.NoError(suite.T(), err)

	// Wait for async processing
	time.Sleep(100 * time.Millisecond)

	// Stream commitments and verify order
	commitmentChan := make(chan *models.CertificationRequest, 200)
	streamCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	go func() {
		_ = suite.storage.StreamCertificationRequests(streamCtx, commitmentChan)
	}()

	// Collect streamed commitments
	actualOrder := make([]api.StateID, 0, numCommitments)
	timeout := time.After(2 * time.Second)
CollectLoop:
	for {
		select {
		case c := <-commitmentChan:
			actualOrder = append(actualOrder, c.StateID)
			if len(actualOrder) == numCommitments {
				break CollectLoop
			}
		case <-timeout:
			break CollectLoop
		}
	}

	require.Equal(suite.T(), numCommitments, len(actualOrder), "Should stream all commitments")

	// Verify FIFO order
	for i := 0; i < numCommitments; i++ {
		assert.Equal(suite.T(), expectedOrder[i], actualOrder[i],
			"CertificationData at position %d should match (expected: %s, got: %s)",
			i, expectedOrder[i], actualOrder[i])
	}
}

// Test 4: Stream Trimming - Verify stream doesn't grow beyond maxStreamLength
func (suite *RedisTestSuite) TestCommitmentPipeline_StreamTrimming() {
	if testing.Short() {
		suite.T().Skip("Skipping stream trimming test in short mode")
	}

	ctx := suite.ctx

	// Store commitments using StoreBatch for efficiency
	numToStore := 1000

	commitments := make([]*models.CertificationRequest, numToStore)
	for i := 0; i < numToStore; i++ {
		commitments[i] = createTestCommitment()
	}

	err := suite.storage.StoreBatch(ctx, commitments)
	require.NoError(suite.T(), err)

	time.Sleep(100 * time.Millisecond)

	// Verify stream length
	count, err := suite.storage.Count(ctx)
	require.NoError(suite.T(), err)
	assert.Equal(suite.T(), int64(numToStore), count, "Stream should contain all stored commitments")

	// Manually trigger trim (in production this happens periodically)
	suite.storage.trimStream(ctx)

	// Verify count is still within maxStreamLength
	count, err = suite.storage.Count(ctx)
	require.NoError(suite.T(), err)
	assert.LessOrEqual(suite.T(), count, int64(maxStreamLength),
		"Stream length should be <= maxStreamLength after trim")

	suite.T().Logf("Stream length after trim: %d (max: %d)", count, maxStreamLength)
}

// Test 4b: Stream Trimming - only acknowledges safe, already-processed entries
func (suite *RedisTestSuite) TestCommitmentPipeline_StreamTrimmingKeepsPending() {
	if testing.Short() {
		suite.T().Skip("Skipping stream trimming test in short mode")
	}

	ctx := suite.ctx
	suite.storage.batchConfig.MaxStreamLength = 3

	commitments := make([]*models.CertificationRequest, 5)
	for i := 0; i < len(commitments); i++ {
		commitments[i] = createTestCommitment()
	}

	err := suite.storage.StoreBatch(ctx, commitments)
	require.NoError(suite.T(), err)

	time.Sleep(150 * time.Millisecond)

	commitmentChan := make(chan *models.CertificationRequest, 10)
	streamCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	go func() {
		_ = suite.storage.StreamCertificationRequests(streamCtx, commitmentChan)
	}()

	var streamed []*models.CertificationRequest
	timeout := time.After(1 * time.Second)
CollectLoop:
	for {
		select {
		case c := <-commitmentChan:
			streamed = append(streamed, c)
			if len(streamed) == len(commitments) {
				break CollectLoop
			}
		case <-timeout:
			break CollectLoop
		}
	}
	require.Equal(suite.T(), len(commitments), len(streamed), "Should stream all stored commitments")

	ackEntries := make([]interfaces.CertificationRequestAck, 0, 2)
	for _, c := range streamed[:2] {
		ackEntries = append(ackEntries, interfaces.CertificationRequestAck{
			StateID:  c.StateID,
			StreamID: c.StreamID,
		})
	}
	require.NoError(suite.T(), suite.storage.MarkProcessed(ctx, ackEntries))

	suite.storage.trimStream(ctx)

	count, err := suite.storage.Count(ctx)
	require.NoError(suite.T(), err)
	assert.Equal(suite.T(), int64(3), count, "Trim should keep only unacknowledged entries")

	for _, c := range streamed[:2] {
		entries, err := suite.client.XRange(ctx, suite.storage.streamName, c.StreamID, c.StreamID).Result()
		require.NoError(suite.T(), err)
		assert.Empty(suite.T(), entries, "Acked entry should be trimmed")
	}
	for _, c := range streamed[2:] {
		entries, err := suite.client.XRange(ctx, suite.storage.streamName, c.StreamID, c.StreamID).Result()
		require.NoError(suite.T(), err)
		assert.Len(suite.T(), entries, 1, "Pending entry should remain")
	}
}

// Test 5: No Message Loss - All stored commitments eventually stream out
func (suite *RedisTestSuite) TestCommitmentPipeline_NoMessageLoss() {

	ctx := suite.ctx

	// Store commitments with unique IDs using StoreBatch
	numCommitments := 1000
	storedIDs := make(map[string]bool)

	commitments := make([]*models.CertificationRequest, numCommitments)
	for i := 0; i < numCommitments; i++ {
		commitment := createTestCommitment()
		commitments[i] = commitment
		storedIDs[commitment.StateID.String()] = true
	}

	err := suite.storage.StoreBatch(ctx, commitments)
	require.NoError(suite.T(), err)

	// Wait for async processing
	time.Sleep(100 * time.Millisecond)

	// Stream all commitments
	commitmentChan := make(chan *models.CertificationRequest, 2000)
	streamCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	go func() {
		_ = suite.storage.StreamCertificationRequests(streamCtx, commitmentChan)
	}()

	// Collect all streamed commitments
	streamedIDs := make(map[string]bool)
	timeout := time.After(3 * time.Second)
CollectLoop:
	for {
		select {
		case c := <-commitmentChan:
			streamedIDs[c.StateID.String()] = true
			if len(streamedIDs) == numCommitments {
				break CollectLoop
			}
		case <-timeout:
			break CollectLoop
		}
	}

	// Verify all stored commitments were streamed
	require.Equal(suite.T(), len(storedIDs), len(streamedIDs),
		"Should stream exactly the same number of commitments as stored")

	// Verify no missing commitments
	for stateID := range storedIDs {
		assert.True(suite.T(), streamedIDs[stateID],
			"Stored certification request %s was not streamed", stateID)
	}

	// Verify no extra commitments
	for stateID := range streamedIDs {
		assert.True(suite.T(), storedIDs[stateID],
			"Streamed certification request %s was not stored", stateID)
	}
}

// Test 6: StreamCertificationRequests recovers after consumer group deletion by recreating the group.
func (suite *RedisTestSuite) TestCommitmentStream_ConsumerGroupRecovery() {
	ctx := suite.ctx

	// Store initial certification request so the stream goroutine has data to consume.
	initial := createTestCommitment()
	require.NoError(suite.T(), suite.storage.Store(ctx, initial))
	time.Sleep(150 * time.Millisecond) // allow async flush

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	commitmentChan := make(chan *models.CertificationRequest, 4)
	var streamErr error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		streamErr = suite.storage.StreamCertificationRequests(streamCtx, commitmentChan)
	}()

	// Expect the first certification request to arrive.
	select {
	case first := <-commitmentChan:
		require.Equal(suite.T(), initial.StateID, first.StateID)
	case <-time.After(2 * time.Second):
		suite.T().Fatal("did not receive initial certification request before timeout")
	}

	// drop the consumer group while the stream is active.
	err := suite.client.XGroupDestroy(ctx, suite.storage.streamName, consumerGroup).Err()
	require.NoError(suite.T(), err, "failed to destroy consumer group for test")

	// Publish another certification request that should trigger the recovery path.
	nextCommitment := createTestCommitment()
	require.NoError(suite.T(), suite.storage.Store(ctx, nextCommitment))
	time.Sleep(150 * time.Millisecond)

	// The streaming goroutine should recreate the group and deliver the new commitment.
	var received *models.CertificationRequest
	require.Eventually(suite.T(), func() bool {
		select {
		case c := <-commitmentChan:
			received = c
			return c.StateID.String() == nextCommitment.StateID.String()
		default:
			return false
		}
	}, 5*time.Second, 100*time.Millisecond, "stream did not recover after consumer group removal")

	// Validate the streamed commitment.
	require.NotNil(suite.T(), received)
	assert.Equal(suite.T(), nextCommitment.StateID, received.StateID)
	assert.NotEmpty(suite.T(), received.StreamID, "StreamID should be populated after recovery")

	// Confirm the consumer group was recreated.
	groups := suite.client.XInfoGroups(ctx, suite.storage.streamName)
	require.NoError(suite.T(), groups.Err())
	assert.NotEmpty(suite.T(), groups.Val(), "consumer group should have been recreated")

	// Clean up goroutine.
	cancel()
	wg.Wait()
	if streamErr != nil && streamErr != context.Canceled {
		suite.T().Logf("StreamCertificationRequests exit error: %v", streamErr)
	}
}

// setupCustomStorage creates a test Redis storage with custom cleanup interval (suite helper)
func (suite *RedisTestSuite) setupCustomStorage(cleanupInterval time.Duration, maxStreamLen int64) *CommitmentStorage {
	ctx := suite.ctx

	// Create storage with custom cleanup interval and max stream length
	cfg := &BatchConfig{
		FlushInterval:   50 * time.Millisecond,
		MaxBatchSize:    2000,
		CleanupInterval: cleanupInterval,
		MaxStreamLength: maxStreamLen,
	}
	log, _ := logger.New("info", "text", "stdout", false)
	customStorage := NewCommitmentStorage(suite.client, "commitments", "test-server-custom", cfg, log)

	err := customStorage.Initialize(ctx)
	require.NoError(suite.T(), err)

	return customStorage
}

// Test 6: Periodic Cleanup - Verify automatic stream trimming runs periodically
func (suite *RedisTestSuite) TestCommitmentPipeline_PeriodicCleanup() {
	if testing.Short() {
		suite.T().Skip("Skipping periodic cleanup test in short mode")
	}

	ctx := suite.ctx

	// Setup custom storage with special cleanup interval (10K max stream length for testing)
	testMaxStreamLen := int64(10000)
	customStorage := suite.setupCustomStorage(1*time.Second, testMaxStreamLen)
	defer func() {
		customStorage.Cleanup(ctx)
		customStorage.Close(ctx)
	}()

	// Store more than the max stream length to verify trimming works
	targetCount := 15000
	batchSize := 5000
	numBatches := (targetCount + batchSize - 1) / batchSize

	suite.T().Logf("Storing %d commitments (max stream length: %d)...", targetCount, testMaxStreamLen)

	for i := 0; i < numBatches; i++ {
		remaining := targetCount - (i * batchSize)
		currentBatchSize := batchSize
		if remaining < batchSize {
			currentBatchSize = remaining
		}

		batch := make([]*models.CertificationRequest, currentBatchSize)
		for j := 0; j < currentBatchSize; j++ {
			batch[j] = createTestCommitment()
		}

		err := customStorage.StoreBatch(ctx, batch)
		require.NoError(suite.T(), err)
	}

	// Wait for async processing
	time.Sleep(200 * time.Millisecond)

	// Stream and ack all commitments so trimming can safely remove them
	commitmentChan := make(chan *models.CertificationRequest, 2000)
	streamCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	go func() {
		_ = customStorage.StreamCertificationRequests(streamCtx, commitmentChan)
	}()

	var received []*models.CertificationRequest
	timeout := time.After(4 * time.Second)
CollectLoop:
	for {
		select {
		case c := <-commitmentChan:
			received = append(received, c)
			if len(received) == targetCount {
				break CollectLoop
			}
		case <-timeout:
			break CollectLoop
		}
	}
	require.Equal(suite.T(), targetCount, len(received), "Should stream all commitments before cleanup")
	require.NoError(suite.T(), customStorage.MarkProcessed(ctx, toAckEntries(received)))

	// Check initial count (may be full or already trimmed depending on timing)
	countBefore, err := customStorage.Count(ctx)
	require.NoError(suite.T(), err)
	suite.T().Logf("Stream count after storage: %d (target: %d, max: %d)", countBefore, targetCount, testMaxStreamLen)

	// If stream exceeds max, wait for periodic cleanup (runs every 1 second)
	if countBefore > testMaxStreamLen {
		suite.T().Log("Waiting for periodic cleanup to trim stream...")
		time.Sleep(1500 * time.Millisecond)

		countAfter, err := customStorage.Count(ctx)
		require.NoError(suite.T(), err)
		suite.T().Logf("Stream count after cleanup: %d (max: %d)", countAfter, testMaxStreamLen)

		assert.LessOrEqual(suite.T(), countAfter, testMaxStreamLen,
			"Stream should be trimmed to maxStreamLength after periodic cleanup")
	}

	// Store more commitments to exceed limit again
	suite.T().Log("Storing 3K more commitments...")
	moreBatch := make([]*models.CertificationRequest, 3000)
	for j := 0; j < 3000; j++ {
		moreBatch[j] = createTestCommitment()
	}
	err = customStorage.StoreBatch(ctx, moreBatch)
	require.NoError(suite.T(), err)

	time.Sleep(200 * time.Millisecond)

	countBeforeSecond, err := customStorage.Count(ctx)
	require.NoError(suite.T(), err)
	suite.T().Logf("Stream count before second cleanup: %d", countBeforeSecond)

	// Wait for second periodic cleanup cycle
	suite.T().Log("Waiting for second cleanup cycle...")
	time.Sleep(1200 * time.Millisecond)

	countFinal, err := customStorage.Count(ctx)
	require.NoError(suite.T(), err)
	suite.T().Logf("Stream count after second cleanup: %d (max: %d)", countFinal, testMaxStreamLen)

	// Verify still trimmed to limit
	assert.LessOrEqual(suite.T(), countFinal, testMaxStreamLen,
		"Stream should remain within maxStreamLength after second cleanup")
}

// Test 7: Restart Recovery - Verify pending and new messages are both recovered
func (suite *RedisTestSuite) TestCommitmentPipeline_RestartRecovery() {
	if testing.Short() {
		suite.T().Skip("Skipping restart recovery test in short mode")
	}

	ctx := suite.ctx
	storage1 := suite.storage

	// Phase 1: Store 10 commitments and stream them (but don't ACK - simulate crash)
	numPending := 10
	commitments := make([]*models.CertificationRequest, numPending)
	for i := 0; i < numPending; i++ {
		commitments[i] = createTestCommitment()
	}
	require.NoError(suite.T(), storage1.StoreBatch(ctx, commitments))
	time.Sleep(100 * time.Millisecond)

	commitmentChan := make(chan *models.CertificationRequest, 20)
	streamCtx, cancelStream := context.WithTimeout(ctx, 2*time.Second)
	defer cancelStream()

	go func() {
		_ = storage1.StreamCertificationRequests(streamCtx, commitmentChan)
	}()

	var received []*models.CertificationRequest
	timeout := time.After(500 * time.Millisecond)
CollectLoop:
	for {
		select {
		case c := <-commitmentChan:
			received = append(received, c)
			if len(received) == numPending {
				break CollectLoop
			}
		case <-timeout:
			break CollectLoop
		}
	}
	require.Len(suite.T(), received, numPending)

	// Simulate crash: close without ACK
	cancelStream()
	storage1.Close(ctx)

	// Phase 2: Restart and add 5 NEW commitments
	log, _ := logger.New("info", "text", "stdout", false)
	storage2 := NewCommitmentStorage(storage1.client, "commitments", "server-restarted", DefaultBatchConfig(), log)
	require.NoError(suite.T(), storage2.Initialize(ctx))

	numNew := 5
	newCommitments := make([]*models.CertificationRequest, numNew)
	for i := 0; i < numNew; i++ {
		newCommitments[i] = createTestCommitment()
	}
	require.NoError(suite.T(), storage2.StoreBatch(ctx, newCommitments))
	time.Sleep(100 * time.Millisecond)

	// Phase 3: StreamCertificationRequests should recover pending + new in one call
	totalExpected := numPending + numNew
	commitmentChan2 := make(chan *models.CertificationRequest, 20)
	streamCtx2, cancelStream2 := context.WithTimeout(ctx, 3*time.Second)
	defer cancelStream2()

	go func() {
		_ = storage2.StreamCertificationRequests(streamCtx2, commitmentChan2)
	}()

	var allReceived []*models.CertificationRequest
	timeout2 := time.After(1 * time.Second)
CollectLoop2:
	for {
		select {
		case c := <-commitmentChan2:
			allReceived = append(allReceived, c)
			if len(allReceived) == totalExpected {
				break CollectLoop2
			}
		case <-timeout2:
			break CollectLoop2
		}
	}

	assert.Equal(suite.T(), totalExpected, len(allReceived),
		"Should recover all pending and new messages")

	storage2.Close(ctx)
}

// TestGetByStateIDs verifies that GetByStateIDs returns only matching certification requests.
func (suite *RedisTestSuite) TestGetByStateIDs() {
	ctx := suite.ctx
	t := suite.T()

	// Store 5 commitments
	commitments := make([]*models.CertificationRequest, 5)
	for i := 0; i < 5; i++ {
		commitments[i] = createTestCommitment()
	}
	require.NoError(t, suite.storage.StoreBatch(ctx, commitments))
	time.Sleep(100 * time.Millisecond)

	// Request only 3 of them
	stateIDs := []api.StateID{
		commitments[0].StateID,
		commitments[2].StateID,
		commitments[4].StateID,
	}

	result, err := suite.storage.GetByStateIDs(ctx, stateIDs)
	require.NoError(t, err)
	require.Len(t, result, 3, "Should return exactly 3 commitments")

	// Verify correct ones returned
	require.NotNil(t, result[commitments[0].StateID.String()])
	require.NotNil(t, result[commitments[2].StateID.String()])
	require.NotNil(t, result[commitments[4].StateID.String()])
	require.Nil(t, result[commitments[1].StateID.String()])
	require.Nil(t, result[commitments[3].StateID.String()])
}

// TestGetByStateIDs_WithMissingIDs verifies graceful handling of missing IDs.
func (suite *RedisTestSuite) TestGetByStateIDs_WithMissingIDs() {
	ctx := suite.ctx
	t := suite.T()

	// Store 2 commitments
	commitments := make([]*models.CertificationRequest, 2)
	for i := 0; i < 2; i++ {
		commitments[i] = createTestCommitment()
	}
	require.NoError(t, suite.storage.StoreBatch(ctx, commitments))
	time.Sleep(100 * time.Millisecond)

	// Request 3 IDs (one doesn't exist)
	nonExistent := createTestCommitment()
	stateIDs := []api.StateID{
		commitments[0].StateID,
		commitments[1].StateID,
		nonExistent.StateID, // This one doesn't exist in Redis
	}

	result, err := suite.storage.GetByStateIDs(ctx, stateIDs)
	require.NoError(t, err)
	require.Len(t, result, 2, "Should return only 2 existing commitments")
}

// TestGetAllPending_OnlyReturnsPending verifies that GetAllPending returns ONLY
// pending (unACKed) messages, not all messages in the stream.
func (suite *RedisTestSuite) TestGetAllPending_OnlyReturnsPending() {
	ctx := suite.ctx
	t := suite.T()

	// Store 5 commitments
	commitments := make([]*models.CertificationRequest, 5)
	for i := 0; i < 5; i++ {
		commitments[i] = createTestCommitment()
	}
	require.NoError(t, suite.storage.StoreBatch(ctx, commitments))
	time.Sleep(100 * time.Millisecond)

	// Read them via StreamCommitments to make them "pending"
	commitmentChan := make(chan *models.CertificationRequest, 10)
	streamCtx, cancelStream := context.WithTimeout(ctx, 500*time.Millisecond)

	go func() {
		_ = suite.storage.StreamCertificationRequests(streamCtx, commitmentChan)
	}()

	var received []*models.CertificationRequest
	for c := range commitmentChan {
		received = append(received, c)
		if len(received) == 5 {
			break
		}
	}
	cancelStream()
	require.Len(t, received, 5, "Should have received 5 commitments")

	// ACK 3 of them
	ackEntries := make([]interfaces.CertificationRequestAck, 3)
	for i := 0; i < 3; i++ {
		ackEntries[i] = interfaces.CertificationRequestAck{
			StateID:  received[i].StateID,
			StreamID: received[i].StreamID,
		}
	}
	require.NoError(t, suite.storage.MarkProcessed(ctx, ackEntries))

	// Verify CountUnprocessed reports backlog=2 (pending=2, lag=0)
	count, err := suite.storage.CountUnprocessed(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(2), count, "Should have 2 unprocessed commitments")

	// GetAllPending should return ONLY the 2 pending, NOT all 5
	pending, err := suite.storage.GetAllPending(ctx)
	require.NoError(t, err)
	require.Len(t, pending, 2, "GetAllPending should return only 2 pending commitments, not all 5")
}

// TestCountUnprocessed_IncludesPendingAndLag verifies CountUnprocessed reports
// full backlog as pending (delivered, unacked) + lag (undelivered).
func (suite *RedisTestSuite) TestCountUnprocessed_IncludesPendingAndLag() {
	ctx := suite.ctx
	t := suite.T()

	// Store 5 commitments in stream.
	commitments := make([]*models.CertificationRequest, 5)
	for i := 0; i < 5; i++ {
		commitments[i] = createTestCommitment()
	}
	require.NoError(t, suite.storage.StoreBatch(ctx, commitments))
	time.Sleep(100 * time.Millisecond)

	// Claim only 3 entries into PEL, leaving 2 as undelivered lag.
	streams, err := suite.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    consumerGroup,
		Consumer: suite.storage.consumerID,
		Streams:  []string{suite.storage.streamName, ">"},
		Count:    3,
		Block:    2 * time.Second,
	}).Result()
	require.NoError(t, err)

	claimed := 0
	for _, stream := range streams {
		claimed += len(stream.Messages)
	}
	require.Equal(t, 3, claimed, "Should claim exactly 3 entries")

	// Backlog = pending(3) + lag(2) = 5.
	count, err := suite.storage.CountUnprocessed(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(5), count, "CountUnprocessed should include both pending and lag")
}

// TestGetByStateIDs_BatchesCorrectly verifies XRangeN reads in batches, not entire stream.
func (suite *RedisTestSuite) TestGetByStateIDs_BatchesCorrectly() {
	ctx := suite.ctx
	t := suite.T()

	const totalMessages = 15000
	const batchSize = 10000

	commitments := make([]*models.CertificationRequest, totalMessages)
	for i := 0; i < totalMessages; i++ {
		commitments[i] = createTestCommitment()
	}
	require.NoError(t, suite.storage.StoreBatch(ctx, commitments))
	time.Sleep(200 * time.Millisecond)

	// Call XRangeN as GetByStateIDs should do (with Count limit)
	messages, err := suite.client.XRangeN(ctx, suite.storage.streamName, "0", "+", batchSize).Result()
	require.NoError(t, err)

	// Should return at most batchSize, not all 15000
	require.LessOrEqual(t, len(messages), batchSize,
		"XRangeN should return at most %d messages, got %d", batchSize, len(messages))
}

// TestGetByStateIDs_FindsAcrossMultipleBatches verifies pagination works
// when the requested ID is beyond the first batch.
func (suite *RedisTestSuite) TestGetByStateIDs_FindsAcrossMultipleBatches() {
	ctx := suite.ctx
	t := suite.T()

	// Store 25000 messages (requires 3 batches of 10000 to scan).
	// Push in sub-batches so no single Redis pipeline flush gets overlarge.
	const totalMessages = 25000
	const storeChunk = 5000
	commitments := make([]*models.CertificationRequest, totalMessages)
	for i := 0; i < totalMessages; i++ {
		commitments[i] = createTestCommitment()
	}
	for start := 0; start < totalMessages; start += storeChunk {
		end := start + storeChunk
		if end > totalMessages {
			end = totalMessages
		}
		require.NoError(t, suite.storage.StoreBatch(ctx, commitments[start:end]))
	}
	time.Sleep(300 * time.Millisecond)

	// Request the LAST commitment - requires scanning all batches
	stateIDs := []api.StateID{commitments[totalMessages-1].StateID}

	result, err := suite.storage.GetByStateIDs(ctx, stateIDs)
	require.NoError(t, err)
	require.Len(t, result, 1, "Should find the commitment in the last batch")
	require.NotNil(t, result[commitments[totalMessages-1].StateID.String()])
}

// TestPendingExhausted_ResetOnStreamRestart: after a reset, a restarted
// streamer on the same CommitmentStorage reclaims previously-unacked entries
// before consuming new ones.
func (suite *RedisTestSuite) TestPendingExhausted_ResetOnStreamRestart() {
	ctx := suite.ctx
	t := suite.T()

	firstBatch := []*models.CertificationRequest{
		createTestCommitment(),
		createTestCommitment(),
		createTestCommitment(),
	}
	require.NoError(t, suite.storage.StoreBatch(ctx, firstBatch))

	stream1Ctx, cancel1 := context.WithCancel(ctx)
	stream1Ch := make(chan *models.CertificationRequest, 10)
	stream1Done := make(chan struct{})
	go func() {
		_ = suite.storage.StreamCertificationRequests(stream1Ctx, stream1Ch)
		close(stream1Done)
	}()

	received1 := make([]*models.CertificationRequest, 0, len(firstBatch))
	collectDeadline := time.After(2 * time.Second)
CollectFirst:
	for len(received1) < len(firstBatch) {
		select {
		case c := <-stream1Ch:
			received1 = append(received1, c)
		case <-collectDeadline:
			break CollectFirst
		}
	}
	require.Len(t, received1, len(firstBatch),
		"stream #1 must deliver all stored commitments")

	cancel1()
	<-stream1Done

	secondBatch := []*models.CertificationRequest{
		createTestCommitment(),
		createTestCommitment(),
	}
	require.NoError(t, suite.storage.StoreBatch(ctx, secondBatch))

	suite.storage.ResetPendingSweep()

	stream2Ctx, cancel2 := context.WithCancel(ctx)
	defer cancel2()
	stream2Ch := make(chan *models.CertificationRequest, 10)
	stream2Done := make(chan struct{})
	go func() {
		_ = suite.storage.StreamCertificationRequests(stream2Ctx, stream2Ch)
		close(stream2Done)
	}()
	defer func() {
		cancel2()
		<-stream2Done
	}()

	received2 := make([]*models.CertificationRequest, 0, len(firstBatch)+len(secondBatch))
	windowDeadline := time.After(1 * time.Second)
Collect2:
	for {
		select {
		case c := <-stream2Ch:
			received2 = append(received2, c)
		case <-windowDeadline:
			break Collect2
		}
	}

	require.Len(t, received2, len(firstBatch)+len(secondBatch),
		"stream #2 must drain the %d pending entries and then deliver the %d new entries",
		len(firstBatch), len(secondBatch))

	firstIDs := make(map[string]struct{}, len(received1))
	for _, c := range received1 {
		firstIDs[c.StateID.String()] = struct{}{}
	}
	secondIDs := make(map[string]struct{}, len(received2))
	for _, c := range received2 {
		secondIDs[c.StateID.String()] = struct{}{}
	}
	for id := range firstIDs {
		_, found := secondIDs[id]
		assert.True(t, found, "pending commitment not redelivered (stateID=%s)", id)
	}
	for _, c := range secondBatch {
		_, found := secondIDs[c.StateID.String()]
		assert.True(t, found, "new commitment not delivered (stateID=%s)", c.StateID.String())
	}
}

// TestPendingExhausted_ResetWhileStreamerRunning: after a reset, the already
// running streamer reclaims previously-unacked entries without being restarted.
func (suite *RedisTestSuite) TestPendingExhausted_ResetWhileStreamerRunning() {
	ctx := suite.ctx
	t := suite.T()

	commitments := []*models.CertificationRequest{
		createTestCommitment(),
		createTestCommitment(),
		createTestCommitment(),
	}
	require.NoError(t, suite.storage.StoreBatch(ctx, commitments))

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	ch := make(chan *models.CertificationRequest, 10)
	done := make(chan struct{})
	go func() {
		_ = suite.storage.StreamCertificationRequests(streamCtx, ch)
		close(done)
	}()
	defer func() {
		cancel()
		<-done
	}()

	firstDelivery := make(map[string]struct{}, len(commitments))
	firstDeadline := time.After(2 * time.Second)
CollectFirst:
	for len(firstDelivery) < len(commitments) {
		select {
		case c := <-ch:
			firstDelivery[c.StateID.String()] = struct{}{}
		case <-firstDeadline:
			break CollectFirst
		}
	}
	require.Len(t, firstDelivery, len(commitments), "streamer must deliver all stored commitments first")

	suite.storage.ResetPendingSweep()

	redelivered := make(map[string]struct{}, len(commitments))
	secondDeadline := time.After(2 * time.Second)
CollectSecond:
	for len(redelivered) < len(commitments) {
		select {
		case c := <-ch:
			redelivered[c.StateID.String()] = struct{}{}
		case <-secondDeadline:
			break CollectSecond
		}
	}

	require.Len(t, redelivered, len(commitments),
		"running streamer must redeliver all unacked PEL entries after reset")
	for id := range firstDelivery {
		_, found := redelivered[id]
		assert.True(t, found, "pending commitment not redelivered after live reset (stateID=%s)", id)
	}
}

func (suite *RedisTestSuite) TestPendingExhausted_ResetDuringActiveSweepIsNotLost() {
	ctx := suite.ctx
	t := suite.T()

	commitments := []*models.CertificationRequest{
		createTestCommitment(),
		createTestCommitment(),
		createTestCommitment(),
	}
	require.NoError(t, suite.storage.StoreBatch(ctx, commitments))

	// Deliver the entries once so they are all in this consumer's PEL.
	streamCtx, cancelStream := context.WithCancel(ctx)
	streamCh := make(chan *models.CertificationRequest, len(commitments))
	streamDone := make(chan struct{})
	go func() {
		_ = suite.storage.StreamCertificationRequests(streamCtx, streamCh)
		close(streamDone)
	}()
	require.Eventually(t, func() bool {
		return len(streamCh) == len(commitments)
	}, 2*time.Second, 25*time.Millisecond)
	cancelStream()
	<-streamDone

	suite.storage.ResetPendingSweep()
	firstDrainCh := make(chan *models.CertificationRequest, 1)
	firstDrainDone := make(chan error, 1)
	go func() {
		firstDrainDone <- suite.storage.drainPendingForConsumer(ctx, firstDrainCh)
	}()

	// The one-slot channel blocks the active sweep after its first delivery.
	require.Eventually(t, func() bool {
		return len(firstDrainCh) == 1
	}, 2*time.Second, 25*time.Millisecond)
	suite.storage.ResetPendingSweep()

	for range commitments {
		select {
		case <-firstDrainCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out draining first replay sweep")
		}
	}
	require.NoError(t, <-firstDrainDone)
	require.False(t, suite.storage.pendingExhausted.Load(),
		"a reset requested during a sweep must remain visible after that sweep finishes")

	secondDrainCh := make(chan *models.CertificationRequest, len(commitments))
	require.NoError(t, suite.storage.drainPendingForConsumer(ctx, secondDrainCh))
	require.Len(t, secondDrainCh, len(commitments))
	require.True(t, suite.storage.pendingExhausted.Load())
}

func (suite *RedisTestSuite) TestPendingSweepAllowsFreshReadsDespiteAnotherReset() {
	ctx := suite.ctx
	t := suite.T()
	storage := suite.storage
	old := []*models.CertificationRequest{createTestCommitment(), createTestCommitment()}
	require.NoError(t, storage.StoreBatch(ctx, old))
	initial, err := suite.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: consumerGroup, Consumer: storage.consumerID,
		Streams: []string{storage.streamName, ">"}, Count: 2,
	}).Result()
	require.NoError(t, err)
	require.Len(t, initial[0].Messages, 2)

	fresh := createTestCommitment()
	require.NoError(t, storage.StoreBatch(ctx, []*models.CertificationRequest{fresh}))
	storage.ResetPendingSweep()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	stream := make(chan *models.CertificationRequest)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = storage.StreamCertificationRequests(ctx, stream)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	receive := func() api.StateID {
		t.Helper()
		select {
		case request := <-stream:
			return request.StateID
		case <-ctx.Done():
			t.Fatal("timed out receiving a commitment")
			return nil
		}
	}
	require.Equal(t, old[0].StateID, receive())
	// The second delivery blocks the first sweep until after this reset.
	storage.ResetPendingSweep()
	require.Equal(t, old[1].StateID, receive())
	require.Equal(t, fresh.StateID, receive())
}

// TestPendingExhausted_ResetAfterDiscardingLocalBuffer covers the precollector
// discard path: entries already delivered into the local channel are stale when
// Redis PEL is about to become the replay source again.
func (suite *RedisTestSuite) TestPendingExhausted_ResetAfterDiscardingLocalBuffer() {
	ctx := suite.ctx
	t := suite.T()

	commitments := []*models.CertificationRequest{
		createTestCommitment(),
		createTestCommitment(),
		createTestCommitment(),
	}
	require.NoError(t, suite.storage.StoreBatch(ctx, commitments))

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	ch := make(chan *models.CertificationRequest, len(commitments))
	done := make(chan struct{})
	go func() {
		_ = suite.storage.StreamCertificationRequests(streamCtx, ch)
		close(done)
	}()
	defer func() {
		cancel()
		<-done
	}()

	require.Eventually(t, func() bool {
		return len(ch) == len(commitments)
	}, 2*time.Second, 25*time.Millisecond, "streamer should fill the local channel")

	discarded := make(map[string]struct{}, len(commitments))
	for len(discarded) < len(commitments) {
		select {
		case c := <-ch:
			discarded[c.StateID.String()] = struct{}{}
		default:
			t.Fatalf("local buffer drained early: got %d/%d", len(discarded), len(commitments))
		}
	}
	require.Len(t, discarded, len(commitments))

	suite.storage.ResetPendingSweep()

	redelivered := make(map[string]int, len(commitments))
	deadline := time.After(2 * time.Second)
CollectReplay:
	for len(redelivered) < len(commitments) {
		select {
		case c := <-ch:
			redelivered[c.StateID.String()]++
		case <-deadline:
			break CollectReplay
		}
	}

	require.Len(t, redelivered, len(commitments),
		"running streamer must replay all discarded local-buffer entries from PEL")
	for id := range discarded {
		assert.Equal(t, 1, redelivered[id], "stateID=%s should be redelivered exactly once", id)
	}
}

// TestPendingSweep_DeliversEachEntryExactlyOnce: the pending sweep delivers
// each PEL entry to commitmentChan exactly once, regardless of ack timing.
func (suite *RedisTestSuite) TestPendingSweep_DeliversEachEntryExactlyOnce() {
	ctx := suite.ctx
	t := suite.T()

	// Seed the PEL with 3 entries: store + stream without acking.
	commitments := []*models.CertificationRequest{
		createTestCommitment(),
		createTestCommitment(),
		createTestCommitment(),
	}
	require.NoError(t, suite.storage.StoreBatch(ctx, commitments))

	stream1Ctx, cancel1 := context.WithCancel(ctx)
	ch1 := make(chan *models.CertificationRequest, 10)
	done1 := make(chan struct{})
	go func() {
		_ = suite.storage.StreamCertificationRequests(stream1Ctx, ch1)
		close(done1)
	}()

	got := 0
	deadline := time.After(2 * time.Second)
CollectPhase1:
	for got < len(commitments) {
		select {
		case <-ch1:
			got++
		case <-deadline:
			break CollectPhase1
		}
	}
	require.Equal(t, len(commitments), got, "phase 1 must deliver all stored commitments")
	cancel1()
	<-done1

	// Fresh instance starts with pendingExhausted=false and sweeps the PEL.
	log, _ := logger.New("info", "text", "stdout", false)
	storage2 := NewCommitmentStorage(suite.client, "commitments", "test-server", DefaultBatchConfig(), log)
	require.NoError(t, storage2.Initialize(ctx))
	defer storage2.Close(ctx)

	stream2Ctx, cancel2 := context.WithCancel(ctx)
	defer cancel2()
	ch2 := make(chan *models.CertificationRequest, 100)
	go func() {
		_ = storage2.StreamCertificationRequests(stream2Ctx, ch2)
	}()

	deliveries := 0
	seen := map[string]int{}
	windowDeadline := time.After(500 * time.Millisecond)
Collect2:
	for {
		select {
		case c := <-ch2:
			deliveries++
			seen[c.StateID.String()]++
		case <-windowDeadline:
			break Collect2
		}
	}

	require.Equal(t, len(commitments), deliveries,
		"want %d deliveries, got %d", len(commitments), deliveries)
	require.Len(t, seen, len(commitments))
	for id, n := range seen {
		require.Equal(t, 1, n, "stateID=%s delivered %d times", id, n)
	}
}

// TestPendingSweep_DrainsMultipleBatches: the sweep drains a PEL larger than
// one XREADGROUP page exactly once.
func (suite *RedisTestSuite) TestPendingSweep_DrainsMultipleBatches() {
	if testing.Short() {
		suite.T().Skip("skipping multi-batch drain test in short mode")
	}
	ctx := suite.ctx
	t := suite.T()

	const total = 2500
	commitments := make([]*models.CertificationRequest, total)
	for i := 0; i < total; i++ {
		commitments[i] = createTestCommitment()
	}
	require.NoError(t, suite.storage.StoreBatch(ctx, commitments))

	stream1Ctx, cancel1 := context.WithCancel(ctx)
	ch1 := make(chan *models.CertificationRequest, total+100)
	done1 := make(chan struct{})
	go func() {
		_ = suite.storage.StreamCertificationRequests(stream1Ctx, ch1)
		close(done1)
	}()

	got := 0
	deadline := time.After(30 * time.Second)
CollectPhase1:
	for got < total {
		select {
		case <-ch1:
			got++
		case <-deadline:
			break CollectPhase1
		}
	}
	require.Equal(t, total, got)
	cancel1()
	<-done1

	log, _ := logger.New("info", "text", "stdout", false)
	storage2 := NewCommitmentStorage(suite.client, "commitments", "test-server", DefaultBatchConfig(), log)
	require.NoError(t, storage2.Initialize(ctx))
	defer storage2.Close(ctx)

	stream2Ctx, cancel2 := context.WithCancel(ctx)
	defer cancel2()
	ch2 := make(chan *models.CertificationRequest, total+100)
	go func() {
		_ = storage2.StreamCertificationRequests(stream2Ctx, ch2)
	}()

	seen := make(map[string]int, total)
	windowDeadline := time.After(30 * time.Second)
Collect2:
	for len(seen) < total {
		select {
		case c := <-ch2:
			seen[c.StateID.String()]++
		case <-windowDeadline:
			break Collect2
		}
	}

	require.Len(t, seen, total, "want %d unique, got %d", total, len(seen))
	for id, n := range seen {
		require.Equal(t, 1, n, "stateID=%s delivered %d times", id, n)
	}
}

// TestXReadGroupHistory_IDBoundary pins the assumption that XREADGROUP in
// history mode returns entries strictly greater than the supplied ID, which
// the cursor walk in drainPendingForConsumer relies on.
func (suite *RedisTestSuite) TestXReadGroupHistory_IDBoundary() {
	ctx := suite.ctx
	t := suite.T()

	commitments := []*models.CertificationRequest{
		createTestCommitment(),
		createTestCommitment(),
		createTestCommitment(),
	}
	require.NoError(t, suite.storage.StoreBatch(ctx, commitments))

	streamCtx, cancel := context.WithCancel(ctx)
	ch := make(chan *models.CertificationRequest, 10)
	done := make(chan struct{})
	go func() {
		_ = suite.storage.StreamCertificationRequests(streamCtx, ch)
		close(done)
	}()
	got := 0
	deadline := time.After(2 * time.Second)
	for got < len(commitments) {
		select {
		case <-ch:
			got++
		case <-deadline:
			t.Fatal("setup: failed to move commitments into PEL")
		}
	}
	cancel()
	<-done

	probe := func(id string) int {
		res, err := suite.client.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    consumerGroup,
			Consumer: "processor",
			Streams:  []string{"commitments", id},
			Count:    10,
			Block:    0,
		}).Result()
		if errors.Is(err, redis.Nil) {
			return 0
		}
		require.NoError(t, err)
		if len(res) == 0 {
			return 0
		}
		return len(res[0].Messages)
	}

	require.Equal(t, 3, probe("0"), "PEL should hold all 3 entries")

	full, err := suite.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    consumerGroup,
		Consumer: "processor",
		Streams:  []string{"commitments", "0"},
		Count:    10,
		Block:    0,
	}).Result()
	require.NoError(t, err)
	firstID := full[0].Messages[0].ID
	lastID := full[0].Messages[2].ID

	require.Equal(t, 2, probe(firstID), "strict-greater: ID=first should return 2 entries")
	require.Equal(t, 0, probe(lastID), "strict-greater: ID=last should return 0 entries")
}
