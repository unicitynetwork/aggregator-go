package service

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/fxamacker/cbor/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/testcontainers/testcontainers-go/modules/mongodb"
	redisContainer "github.com/testcontainers/testcontainers-go/modules/redis"
	bfttypes "github.com/unicitynetwork/bft-go-base/types"
	bfthex "github.com/unicitynetwork/bft-go-base/types/hex"

	"github.com/unicitynetwork/aggregator-go/internal/config"
	"github.com/unicitynetwork/aggregator-go/internal/events"
	"github.com/unicitynetwork/aggregator-go/internal/gateway"
	"github.com/unicitynetwork/aggregator-go/internal/ha/state"
	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/proofstatus"
	"github.com/unicitynetwork/aggregator-go/internal/round"
	"github.com/unicitynetwork/aggregator-go/internal/sharding"
	"github.com/unicitynetwork/aggregator-go/internal/signing"
	"github.com/unicitynetwork/aggregator-go/internal/smt"
	smtbackend "github.com/unicitynetwork/aggregator-go/internal/smt/backend"
	"github.com/unicitynetwork/aggregator-go/internal/storage"
	"github.com/unicitynetwork/aggregator-go/internal/storage/interfaces"
	"github.com/unicitynetwork/aggregator-go/internal/testutil"
	"github.com/unicitynetwork/aggregator-go/internal/testutil/mongotest"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
	"github.com/unicitynetwork/aggregator-go/pkg/jsonrpc"
)

// AggregatorTestSuite defines the test suite
type AggregatorTestSuite struct {
	suite.Suite
	serverAddr string
	ctx        context.Context
	cleanup    func()
}

// SetupTest runs before each test - ensures clean state
func (suite *AggregatorTestSuite) SetupTest() {
	suite.ctx = context.Background()
	serverAddr, cleanup := setupMongoDBAndAggregator(suite.T(), suite.ctx)
	suite.serverAddr = serverAddr
	suite.cleanup = cleanup
}

// TearDownTest runs after each test - ensures cleanup
func (suite *AggregatorTestSuite) TearDownTest() {
	if suite.cleanup != nil {
		suite.cleanup()
	}
}

func setupMongoDBAndAggregator(t *testing.T, ctx context.Context) (string, func()) {
	var mongoContainer *mongodb.MongoDBContainer

	// Ensure cleanup happens even if setup fails
	defer func() {
		if r := recover(); r != nil {
			if mongoContainer != nil {
				mongoContainer.Terminate(context.Background())
			}
			panic(r)
		}
	}()

	// Start MongoDB container with replica set (required for transactions)
	mongoContainer, err := mongotest.Run(ctx, "mongo:7.0", mongodb.WithReplicaSet("rs0"))
	if err != nil {
		t.Fatalf("Failed to start MongoDB container: %v", err)
	}
	mongoURI, err := mongoContainer.ConnectionString(ctx)
	require.NoError(t, err)
	mongoURI += "&directConnection=true"

	// Start Redis container
	redis, err := redisContainer.Run(ctx, "redis:7-alpine")
	require.NoError(t, err)
	redisURI, err := redis.ConnectionString(ctx)
	require.NoError(t, err)
	redisURL, _ := url.Parse(redisURI)
	redisHost := redisURL.Hostname()
	redisPort, _ := strconv.Atoi(redisURL.Port())

	// Get a free port to avoid conflicts
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()

	// Set environment variables for the aggregator
	os.Setenv("MONGODB_URI", mongoURI)
	os.Setenv("MONGODB_DATABASE", "aggregator_test")
	os.Setenv("PORT", strconv.Itoa(port))
	os.Setenv("HOST", "127.0.0.1")
	os.Setenv("LOG_LEVEL", "warn")
	os.Setenv("DISABLE_HIGH_AVAILABILITY", "true")
	os.Setenv("BFT_ENABLED", "false")
	os.Setenv("BFT_ALLOW_STUB", "true")

	// Load configuration
	cfg, err := config.Load()
	require.NoError(t, err)

	// Configure Redis for commitments
	cfg.Redis = config.RedisConfig{Host: redisHost, Port: redisPort}
	cfg.Storage.UseRedisForCommitments = true
	cfg.Storage.RedisStreamName = "commitments:test"
	cfg.Storage.RedisFlushInterval = 100 * time.Millisecond
	cfg.Storage.RedisMaxBatchSize = 1000
	cfg.Storage.RedisCleanupInterval = 1 * time.Minute
	cfg.Storage.RedisMaxStreamLength = 100000

	// Initialize logger
	log, err := logger.New("warn", "text", "stdout", false)
	require.NoError(t, err)

	// Initialize storage with Redis commitment queue
	commitmentQueue, mongoStorage, err := storage.NewStorage(ctx, cfg, log)
	require.NoError(t, err)
	commitmentQueue.Initialize(ctx)

	// Initialize round manager
	rootAggregatorClient := sharding.NewRootAggregatorClientStub()
	roundManager, err := round.NewRoundManager(ctx, cfg, log, commitmentQueue, mongoStorage, rootAggregatorClient, state.NewSyncStateTracker(), nil, events.NewEventBus(log), smt.NewThreadSafeSMT(smt.NewSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits)), nil)
	require.NoError(t, err)

	// Start the round manager (restores SMT)
	err = roundManager.Start(ctx)
	require.NoError(t, err)

	// In non-HA test mode, we are the leader, so activate the service directly
	err = roundManager.Activate(ctx)
	require.NoError(t, err)

	// Initialize aggregator service
	aggregatorService := NewAggregatorService(cfg, log, roundManager, commitmentQueue, mongoStorage, nil)

	// Initialize gateway server
	server := gateway.NewServer(cfg, log, aggregatorService)

	// Start server in a goroutine
	go func() {
		if err := server.Start(); err != nil && err.Error() != "http: Server closed" {
			t.Logf("Server start error: %v", err)
		}
	}()

	// Wait for the server to be ready
	serverAddr := fmt.Sprintf("http://%s:%s", cfg.Server.Host, cfg.Server.Port)
	t.Logf("Waiting for server at %s", serverAddr)

	require.Eventually(t, func() bool {
		resp, err := http.Get(serverAddr + "/health")
		if err != nil {
			t.Logf("Health check failed: %v", err)
			return false
		}
		defer resp.Body.Close()
		t.Logf("Health check response: %d", resp.StatusCode)
		return resp.StatusCode == http.StatusOK
	}, 10*time.Second, 100*time.Millisecond, "Server failed to start")

	// Return the server address and cleanup function
	return serverAddr, func() {
		// Create shutdown context
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// Stop the server gracefully
		if server != nil {
			t.Logf("Stopping HTTP server...")
			server.Stop(shutdownCtx)
		}

		// Stop round manager gracefully
		if roundManager != nil {
			t.Logf("Stopping round manager...")
			roundManager.Stop(shutdownCtx)
		}

		// Stop containers
		termCtx, termCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer termCancel()
		if redis != nil {
			redis.Terminate(termCtx)
		}
		if mongoContainer != nil {
			mongoContainer.Terminate(termCtx)
		}
	}
}

// Helper function to make JSON-RPC requests and unmarshal responses
func makeJSONRPCRequest[T any](t *testing.T, serverAddr, method, requestID string, params interface{}) T {
	request, err := jsonrpc.NewRequest(method, params, requestID)
	require.NoError(t, err)

	bodyBytes, err := json.Marshal(request)
	require.NoError(t, err)

	httpResponse, err := http.Post(serverAddr, "application/json", bytes.NewReader(bodyBytes))
	require.NoError(t, err)
	defer httpResponse.Body.Close()

	var response jsonrpc.Response
	err = json.NewDecoder(httpResponse.Body).Decode(&response)
	require.NoError(t, err)

	assert.Nil(t, response.Error, fmt.Sprintf("%s should succeed", method))

	resultBytes, err := json.Marshal(response.Result)
	require.NoError(t, err)

	var result T
	err = json.Unmarshal(resultBytes, &result)
	require.NoError(t, err)

	return result
}

// validateInclusionProof validates the v2 inclusion proof wire structure
// and performs end-to-end verification against the originating
// CertificationRequest via the new InclusionCert + UC.IR.h binding.
func validateInclusionProof(t *testing.T, proof *api.InclusionProofV2, req *api.CertificationRequest) {
	assert.NotNil(t, proof.CertificationData, "Should have certification data")
	assert.NotEmpty(t, proof.CertificateBytes, "Should have inclusion cert bytes")
	assert.NotEmpty(t, proof.UnicityCertificate, "Unicity certificate should not be empty")

	assert.NotEmpty(t, proof.CertificationData.OwnerPredicate, "CertificationData should have owner predicate")
	assert.NotEmpty(t, proof.CertificationData.Witness, "CertificationData should have signature")
	assert.NotEmpty(t, proof.CertificationData.SourceStateHash, "CertificationData should have source state hash")
	assert.NotEmpty(t, proof.CertificationData.TransactionHash, "CertificationData should have transaction hash")

	// Verify CBOR round-trip of certification data.
	certDataBytes, err := cbor.Marshal(proof.CertificationData)
	require.NoError(t, err, "CertificationData should be CBOR encodable")
	assert.NotEmpty(t, certDataBytes, "CBOR encoded certification data should not be empty")
	var decodedAuth api.CertificationData
	require.NoError(t, cbor.Unmarshal(certDataBytes, &decodedAuth))

	// Wire-decode the inclusion certificate and verify the local path: the
	// SMT cert applied to (key, tx hash) reproduces UC.IR.h. This test does
	// not load a trust base, so it exercises only the local side of the v2
	// contract; the full certified path (uc.Verify + shard-ID equality) is
	// covered by the bft-sharding e2e integration test.
	var cert api.InclusionCert
	require.NoError(t, cert.UnmarshalBinary(proof.CertificateBytes), "InclusionCert must decode")

	rootRaw, err := proof.UCInputRecordHashRaw()
	require.NoError(t, err, "UC.IR.h must be extractable")
	key, err := req.StateID.GetTreeKey()
	require.NoError(t, err)
	require.NotNil(t, proof.ReferenceTime)
	leafValue := api.LeafValue(req.CertificationData.TransactionHash.DataBytes(), *proof.ReferenceTime)
	require.NoError(t,
		cert.Verify(key, leafValue, rootRaw, api.InclusionProofV2HashAlgorithm),
		"v2 inclusion cert must verify against UC.IR.h")
}

// TestInclusionProofMissingRecord tests getting inclusion proof for non-existent record
func (suite *AggregatorTestSuite) TestInclusionProofMissingRecord() {
	// First, submit some commitments and wait for block processing to ensure we have blocks
	testCommitments := createTestCertificationRequests(suite.T(), 1)
	submitResponse := makeJSONRPCRequest[api.CertificationResponse](suite.T(),
		suite.serverAddr, "certification_request", "submit-setup", testCommitments[0],
	)
	suite.Equal("SUCCESS", submitResponse.Status)

	// Wait for block processing
	time.Sleep(3 * time.Second)

	// Now test non-inclusion proof for a raw 32-byte v2 state ID that has
	// never been submitted.
	stateId := strings.Repeat("00", api.StateTreeKeyLengthBytes)
	inclusionProof := makeJSONRPCRequest[api.GetInclusionProofResponseV2](suite.T(),
		suite.serverAddr,
		"get_inclusion_proof.v2",
		"test-request-id",
		&api.GetInclusionProofRequestV2{StateID: api.RequireNewImprintV2(stateId)},
	)

	// v2 non-inclusion: ExclusionCert wire path is not yet implemented. The
	// service returns an empty-cert payload with CertificationData == nil
	// plus a bound UnicityCertificate for round-trip.
	suite.Nil(inclusionProof.InclusionProof.CertificationData)
	suite.Empty(inclusionProof.InclusionProof.CertificateBytes)
	suite.NotEmpty(inclusionProof.InclusionProof.UnicityCertificate, "Non-inclusion proof should include UnicityCertificate")
}

func TestGetInclusionProofShardMismatch(t *testing.T) {
	shardingCfg := config.ShardingConfig{
		Mode: config.ShardingModeChild,
		Child: config.ChildConfig{
			ShardID: 4,
		},
	}
	tree := smt.NewChildSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits, shardingCfg.Child.ShardID)
	service := newAggregatorServiceForTest(t, shardingCfg, tree)

	// Raw 32-byte v2 stateId whose shard-prefix bits don't match shard 4
	// (=0b100, big-endian bits 1:0 = 00). Byte 0 = 0x80 sets big-endian bit 0,
	// so it routes to a different shard.
	invalidShardID := api.RequireNewImprintV2("80" + strings.Repeat("00", api.StateTreeKeyLengthBytes-1))
	_, err := service.GetInclusionProofV2(context.Background(), &api.GetInclusionProofRequestV2{StateID: invalidShardID})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "state ID validation failed")
}

func TestGetInclusionProofInvalidRequestFormat(t *testing.T) {
	shardingCfg := config.ShardingConfig{
		Mode: config.ShardingModeChild,
		Child: config.ChildConfig{
			ShardID: 4,
		},
	}
	tree := smt.NewChildSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits, shardingCfg.Child.ShardID)
	service := newAggregatorServiceForTest(t, shardingCfg, tree)

	_, err := service.GetInclusionProofV2(context.Background(), &api.GetInclusionProofRequestV2{StateID: api.ImprintV2([]byte("zz"))})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "state ID validation failed")
}

func TestGetInclusionProofSMTUnavailable(t *testing.T) {
	shardingCfg := config.ShardingConfig{
		Mode: config.ShardingModeChild,
		Child: config.ChildConfig{
			ShardID: 4,
		},
	}
	service := newAggregatorServiceForTest(t, shardingCfg, nil)

	// Raw 32-byte v2 stateId; all-zero shard-prefix bits match shard 4 (expected = 0b00).
	validID := api.RequireNewImprintV2(strings.Repeat("00", api.StateTreeKeyLengthBytes))
	_, err := service.GetInclusionProofV2(t.Context(), &api.GetInclusionProofRequestV2{StateID: validID})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "merkle tree not initialized")
}

func TestInclusionProofInvalidPathLength(t *testing.T) {
	shardingCfg := config.ShardingConfig{
		Mode: config.ShardingModeStandalone,
	}
	tree := smt.NewSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits)
	service := newAggregatorServiceForTest(t, shardingCfg, tree)

	// Drop one byte from the canonical 32-byte stateId — v2 strict enforcement
	// must reject it at length validation, before any SMT traversal.
	validID := createTestCertificationRequests(t, 1)[0].StateID
	require.Len(t, validID, api.StateTreeKeyLengthBytes)
	badID := api.ImprintV2(append([]byte(nil), validID[:len(validID)-1]...))

	_, err := service.GetInclusionProofV2(context.Background(), &api.GetInclusionProofRequestV2{StateID: badID})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid state ID length")
}

func TestGetInclusionProofV2Child_ComposesParentFragment(t *testing.T) {
	shardingCfg := config.ShardingConfig{
		Mode:          config.ShardingModeChild,
		ShardIDLength: 2,
		Child: config.ChildConfig{
			ShardID: 4, // shard prefix bits 00
		},
	}

	stateID := api.RequireNewImprintV2(strings.Repeat("00", api.StateTreeKeyLengthBytes))
	sourceStateHash := api.RequireNewImprintV2("10" + strings.Repeat("00", api.StateTreeKeyLengthBytes-1))
	transactionHash := api.RequireNewImprintV2("20" + strings.Repeat("00", api.StateTreeKeyLengthBytes-1))

	childTree := smt.NewChildSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits, shardingCfg.Child.ShardID)
	path, err := stateID.GetPath()
	require.NoError(t, err)
	const referenceTime uint64 = 1755000000
	require.NoError(t, childTree.AddLeaf(path, api.LeafValue(transactionHash.DataBytes(), referenceTime)))
	childRoot := childTree.GetRootHashRaw()

	parentTree := smt.NewParentSparseMerkleTree(api.SHA256, shardingCfg.ShardIDLength)
	require.NoError(t, smt.NewThreadSafeSMT(parentTree).AddPreHashedLeaf(big.NewInt(int64(shardingCfg.Child.ShardID)), childRoot))
	parentRoot := parentTree.GetRootHashRaw()
	parentFragment, err := parentTree.GetShardInclusionFragment(shardingCfg.Child.ShardID)
	require.NoError(t, err)
	require.NotNil(t, parentFragment)

	parentUC := testChildProofUC(t, 9, parentRoot)
	block := models.NewBlock(
		api.NewBigIntFromUint64(3),
		"test-chain",
		shardingCfg.Child.ShardID,
		"v",
		"f",
		api.HexBytes(childRoot),
		nil,
		parentUC,
		1755000000,
	)
	block.ParentFragment = parentFragment
	block.ParentBlockNumber = 9
	block.Finalized = true

	record := &models.AggregatorRecord{
		Version: 2,
		StateID: stateID,
		CertificationData: models.CertificationData{
			OwnerPredicate:  api.Predicate{Engine: 1, Code: []byte{0x01}, Params: []byte{0x02}},
			SourceStateHash: sourceStateHash,
			TransactionHash: transactionHash,
			ExpiresAt:       ptr(referenceTime + 3600),
			Witness:         []byte{0x01, 0x02},
		},
		ReferenceTime: referenceTime,
		BlockNumber:   api.NewBigIntFromUint64(1),
		LeafIndex:     api.NewBigIntFromUint64(0),
		CreatedAt:     api.Now(),
	}

	service := newAggregatorServiceForTest(t, shardingCfg, childTree)
	service.storage = &testStorage{
		blockStorage: &testBlockStorage{latestByRoot: map[string]*models.Block{block.RootHash.String(): block}},
		recordStorage: &testAggregatorRecordStorage{
			byStateID: map[string]*models.AggregatorRecord{stateID.String(): record},
		},
	}

	resp, err := service.GetInclusionProofV2(context.Background(), &api.GetInclusionProofRequestV2{StateID: stateID})
	require.NoError(t, err)
	require.Equal(t, uint64(9), resp.BlockNumber)
	require.NotNil(t, resp.InclusionProof)
	require.Equal(t, parentUC, api.HexBytes(resp.InclusionProof.UnicityCertificate))

	req := &api.CertificationRequest{
		StateID: stateID,
		CertificationData: api.CertificationData{
			OwnerPredicate:  record.CertificationData.OwnerPredicate,
			SourceStateHash: record.CertificationData.SourceStateHash,
			TransactionHash: record.CertificationData.TransactionHash,
			ExpiresAt:       record.CertificationData.ExpiresAt,
			Witness:         record.CertificationData.Witness,
		},
	}
	validateInclusionProof(t, resp.InclusionProof, req)
}

func TestGetInclusionProofV2Child_NonInclusionUsesParentBundleMetadata(t *testing.T) {
	shardingCfg := config.ShardingConfig{
		Mode:          config.ShardingModeChild,
		ShardIDLength: 2,
		Child: config.ChildConfig{
			ShardID: 4,
		},
	}

	childTree := smt.NewChildSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits, shardingCfg.Child.ShardID)
	parentUC := testChildProofUC(t, 12, childTree.GetRootHashRaw())
	block := models.NewBlock(
		api.NewBigIntFromUint64(4),
		"test-chain",
		shardingCfg.Child.ShardID,
		"v",
		"f",
		api.HexBytes(childTree.GetRootHashRaw()),
		nil,
		parentUC,
		1755000000,
	)
	block.ParentBlockNumber = 12
	block.Finalized = true

	service := newAggregatorServiceForTest(t, shardingCfg, childTree)
	service.storage = &testStorage{
		blockStorage:  &testBlockStorage{latestByRoot: map[string]*models.Block{block.RootHash.String(): block}},
		recordStorage: &testAggregatorRecordStorage{byStateID: map[string]*models.AggregatorRecord{}},
	}

	stateID := api.RequireNewImprintV2(strings.Repeat("00", api.StateTreeKeyLengthBytes))
	resp, err := service.GetInclusionProofV2(context.Background(), &api.GetInclusionProofRequestV2{StateID: stateID})
	require.NoError(t, err)
	require.Equal(t, uint64(12), resp.BlockNumber)
	require.Nil(t, resp.InclusionProof.CertificationData)
	require.Empty(t, resp.InclusionProof.CertificateBytes)
	require.Equal(t, parentUC, api.HexBytes(resp.InclusionProof.UnicityCertificate))
}

// TestInclusionProof tests the complete inclusion proof workflow
func (suite *AggregatorTestSuite) TestInclusionProof() {
	// 1) Send commitments
	testRequests := createTestCertificationRequests(suite.T(), 3)

	for i, req := range testRequests {
		submitResponse := makeJSONRPCRequest[api.CertificationResponse](
			suite.T(), suite.serverAddr, "certification_request", fmt.Sprintf("submit-%d", i), req)

		suite.Equal("SUCCESS", submitResponse.Status, "Should return SUCCESS status")
	}

	// Wait for block processing
	time.Sleep(3 * time.Second)

	// 2) Verify inclusion proofs and store bound UC roots for the stability
	//    check below. With the v2 wire, the authoritative root identity is
	//    UC.IR.h, sourced from the proof's UnicityCertificate.
	firstBatchRoots := make(map[string]string) // stateID => hex(UC.IR.h)

	for _, req := range testRequests {
		proofRequest := &api.GetInclusionProofRequestV2{StateID: req.StateID}
		proofResponse := makeJSONRPCRequest[api.GetInclusionProofResponseV2](
			suite.T(), suite.serverAddr, "get_inclusion_proof.v2", "get-proof", proofRequest)

		// Validate inclusion proof structure and encoding + end-to-end verify.
		validateInclusionProof(suite.T(), proofResponse.InclusionProof, req)

		rootRaw, err := proofResponse.InclusionProof.UCInputRecordHashRaw()
		suite.Require().NoError(err)
		firstBatchRoots[req.StateID.String()] = hex.EncodeToString(rootRaw)
	}

	// 3) Send more requests
	additionalRequests := createTestCertificationRequests(suite.T(), 2)

	for i, req := range additionalRequests {
		makeJSONRPCRequest[api.CertificationResponse](
			suite.T(), suite.serverAddr, "certification_request", fmt.Sprintf("additional-submit-%d", i), req)
	}

	// Wait for new block processing
	time.Sleep(3 * time.Second)

	// 4) Verify original commitments now reference current root hash (UC.IR.h).
	for _, req := range testRequests {
		proofRequest := &api.GetInclusionProofRequestV2{StateID: req.StateID}
		proofResponse := makeJSONRPCRequest[api.GetInclusionProofResponseV2](
			suite.T(), suite.serverAddr, "get_inclusion_proof.v2", "stability-check", proofRequest)

		currentRootRaw, err := proofResponse.InclusionProof.UCInputRecordHashRaw()
		suite.Require().NoError(err)
		currentRootHash := hex.EncodeToString(currentRootRaw)

		originalRootHash, exists := firstBatchRoots[req.StateID.String()]
		suite.True(exists, "Should have stored original root hash for %s", req.StateID)
		// With on-demand proof generation, the root hash should now be different (current SMT state)
		suite.NotEqual(originalRootHash, currentRootHash,
			"Root hash in inclusion proof should be current (not original) for StateID %s. Original: %s, Current: %s",
			req.StateID, originalRootHash, currentRootHash)

		// Validate that the proof is still valid for the commitment
		validateInclusionProof(suite.T(), proofResponse.InclusionProof, req)
	}
}

// TestAggregatorTestSuite runs the test suite
func TestAggregatorTestSuite(t *testing.T) {
	suite.Run(t, new(AggregatorTestSuite))
}

func createTestCertificationRequests(t *testing.T, count int) []*api.CertificationRequest {
	requests := make([]*api.CertificationRequest, count)

	for i := 0; i < count; i++ {
		privateKey, err := btcec.NewPrivateKey()
		require.NoError(t, err, "Failed to generate private key")
		publicKeyBytes := privateKey.PubKey().SerializeCompressed()
		ownerPredicate := api.NewPayToPublicKeyPredicate(publicKeyBytes)

		stateData := make([]byte, 32)
		for j := range stateData {
			stateData[j] = byte(i*32 + j + 1)
		}
		sourceStateHash := signing.CreateDataHash(stateData)

		stateID, err := api.CreateStateID(ownerPredicate, sourceStateHash)
		require.NoError(t, err, "Failed to create state ID")

		transactionData := make([]byte, 32)
		for j := range transactionData {
			transactionData[j] = byte(i*64 + j + 1)
		}
		transactionHash := signing.CreateDataHash(transactionData)

		// Sign the transaction
		signingService := signing.NewSigningService()
		certData := &api.CertificationData{
			OwnerPredicate:  ownerPredicate,
			SourceStateHash: sourceStateHash,
			TransactionHash: transactionHash,
			ExpiresAt:       testutil.ExpiresAt(),
		}
		require.NoError(t, signingService.SignCertData(certData, privateKey.Serialize()))

		requests[i] = &api.CertificationRequest{
			StateID:           stateID,
			CertificationData: *certData,
		}
	}

	return requests
}

func TestCertificationRequestDoesNotTouchSMTBackend(t *testing.T) {
	ctx := context.Background()
	log, err := logger.New("error", "text", "stdout", false)
	require.NoError(t, err)

	backend := &countingSMTBackend{}
	queue := &recordingCommitmentQueue{}
	shardingCfg := config.ShardingConfig{Mode: config.ShardingModeBFTShard}
	service := &AggregatorService{
		config: &config.Config{
			Processing: config.ProcessingConfig{SkipDuplicateCheck: true},
			Sharding:   shardingCfg,
		},
		logger:                        log,
		commitmentQueue:               queue,
		roundManager:                  &stubRoundManager{backend: backend, referenceTime: 1},
		certificationRequestValidator: signing.NewCertificationRequestValidator(shardingCfg, bfttypes.ShardID{}),
	}

	req := createTestCertificationRequests(t, 1)[0]
	resp, err := service.CertificationRequest(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "SUCCESS", resp.Status)
	require.Len(t, queue.stored, 1)
	require.Equal(t, 0, backend.calls, "submit path must not read or write the SMT")
}

// A third party that sees the owner's request first can submit the high-S twin of its
// signature (s' = n - s, v' = v ^ 1). The twin must be rejected at admission, so the genuine
// copy is the one certified.
func TestCertificationRequestRejectsHighSTwinThenCertifiesGenuine(t *testing.T) {
	ctx := context.Background()
	log, err := logger.New("error", "text", "stdout", false)
	require.NoError(t, err)

	queue := &recordingCommitmentQueue{}
	shardingCfg := config.ShardingConfig{Mode: config.ShardingModeBFTShard}
	service := &AggregatorService{
		config:                        &config.Config{Processing: config.ProcessingConfig{SkipDuplicateCheck: true}, Sharding: shardingCfg},
		logger:                        log,
		commitmentQueue:               queue,
		roundManager:                  &stubRoundManager{referenceTime: 1},
		certificationRequestValidator: signing.NewCertificationRequestValidator(shardingCfg, bfttypes.ShardID{}),
	}

	genuine := createTestCertificationRequests(t, 1)[0]
	sig := genuine.CertificationData.Witness
	twinWitness := make([]byte, 65)
	copy(twinWitness, sig[:32])
	new(big.Int).Sub(btcec.S256().N, new(big.Int).SetBytes(sig[32:64])).FillBytes(twinWitness[32:64])
	twinWitness[64] = sig[64] ^ 1
	twin := *genuine
	twin.CertificationData.Witness = twinWitness

	resp, err := service.CertificationRequest(ctx, &twin)
	require.NoError(t, err)
	require.Equal(t, "SIGNATURE_VERIFICATION_FAILED", resp.Status)
	require.Empty(t, queue.stored)

	resp, err = service.CertificationRequest(ctx, genuine)
	require.NoError(t, err)
	require.Equal(t, "SUCCESS", resp.Status)
	require.Len(t, queue.stored, 1)
	require.Equal(t, []byte(sig), []byte(queue.stored[0].CertificationData.Witness))
}

func TestCertificationRequestAssignsDefaultTimeoutFromConsensusTime(t *testing.T) {
	ctx := context.Background()
	log, err := logger.New("error", "text", "stdout", false)
	require.NoError(t, err)

	const referenceTime uint64 = 1755000000
	queue := &recordingCommitmentQueue{}
	shardingCfg := config.ShardingConfig{Mode: config.ShardingModeBFTShard}
	req := createTestCertificationRequests(t, 1)[0]
	req.CertificationData.Version = 0
	req.CertificationData.ExpiresAt = nil
	service := &AggregatorService{
		config: &config.Config{Processing: config.ProcessingConfig{
			SkipDuplicateCheck: true, DefaultRequestTTL: 90 * time.Minute,
		}, Sharding: shardingCfg},
		logger: log, commitmentQueue: queue,
		roundManager:                  &stubRoundManager{referenceTime: referenceTime},
		certificationRequestValidator: signing.NewCertificationRequestValidator(shardingCfg, bfttypes.ShardID{}),
	}

	resp, err := service.CertificationRequest(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "SUCCESS", resp.Status)
	require.Len(t, queue.stored, 1)
	require.Nil(t, queue.stored[0].CertificationData.ExpiresAt)
	require.Equal(t, referenceTime+5400, queue.stored[0].EffectiveTimeout)
}

func TestCertificationRequestWithoutConsensusTimeReturnsServiceNotReady(t *testing.T) {
	ctx := context.Background()
	log, err := logger.New("error", "text", "stdout", false)
	require.NoError(t, err)
	queue := &recordingCommitmentQueue{}
	shardingCfg := config.ShardingConfig{Mode: config.ShardingModeBFTShard}
	service := &AggregatorService{
		config: &config.Config{Processing: config.ProcessingConfig{SkipDuplicateCheck: true}, Sharding: shardingCfg},
		logger: log, commitmentQueue: queue, roundManager: &stubRoundManager{},
		certificationRequestValidator: signing.NewCertificationRequestValidator(shardingCfg, bfttypes.ShardID{}),
	}

	resp, err := service.CertificationRequest(ctx, createTestCertificationRequests(t, 1)[0])
	require.NoError(t, err)
	require.Equal(t, api.CertificationStatusServiceNotReady, resp.Status)
	require.Empty(t, queue.stored)
}

// A request whose timeout the current reference time has already reached is
// rejected on arrival, distinctly from a double-spend, and never reaches the
// queue.
func TestCertificationRequestRejectsAnExpiredRequest(t *testing.T) {
	ctx := context.Background()
	log, err := logger.New("error", "text", "stdout", false)
	require.NoError(t, err)

	queue := &recordingCommitmentQueue{}
	shardingCfg := config.ShardingConfig{Mode: config.ShardingModeBFTShard}
	req := createTestCertificationRequests(t, 1)[0]
	service := &AggregatorService{
		config: &config.Config{
			Processing: config.ProcessingConfig{SkipDuplicateCheck: true},
			Sharding:   shardingCfg,
		},
		logger:                        log,
		commitmentQueue:               queue,
		roundManager:                  &stubRoundManager{referenceTime: *req.CertificationData.ExpiresAt},
		certificationRequestValidator: signing.NewCertificationRequestValidator(shardingCfg, bfttypes.ShardID{}),
	}

	resp, err := service.CertificationRequest(ctx, req)
	require.NoError(t, err)
	require.Equal(t, api.CertificationStatusRequestExpired, resp.Status)
	require.Empty(t, queue.stored)
}

// The timeout is exclusive: a round one second short of it still admits.
func TestCertificationRequestAcceptsOnTheTimeoutBoundary(t *testing.T) {
	ctx := context.Background()
	log, err := logger.New("error", "text", "stdout", false)
	require.NoError(t, err)

	queue := &recordingCommitmentQueue{}
	shardingCfg := config.ShardingConfig{Mode: config.ShardingModeBFTShard}
	req := createTestCertificationRequests(t, 1)[0]
	service := &AggregatorService{
		config: &config.Config{
			Processing: config.ProcessingConfig{SkipDuplicateCheck: true},
			Sharding:   shardingCfg,
		},
		logger:                        log,
		commitmentQueue:               queue,
		roundManager:                  &stubRoundManager{referenceTime: *req.CertificationData.ExpiresAt - 1},
		certificationRequestValidator: signing.NewCertificationRequestValidator(shardingCfg, bfttypes.ShardID{}),
	}

	resp, err := service.CertificationRequest(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "SUCCESS", resp.Status)
	require.Len(t, queue.stored, 1)
}

func TestGetInclusionProofUsesCachedProofMetadata(t *testing.T) {
	ctx := context.Background()
	log, err := logger.New("error", "text", "stdout", false)
	require.NoError(t, err)

	req := createTestCertificationRequests(t, 1)[0]
	tree := smt.NewSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits)
	path, err := req.StateID.GetPath()
	require.NoError(t, err)
	const referenceTime uint64 = 1755000000
	require.NoError(t, tree.AddLeaf(path,
		api.LeafValue(req.CertificationData.TransactionHash.DataBytes(), referenceTime)))

	rootHash := api.HexBytes(tree.GetRootHashRaw())
	uc := testChildProofUC(t, 9, rootHash)
	block := models.NewBlock(
		api.NewBigIntFromUint64(9),
		"test-chain",
		0,
		"v",
		"f",
		rootHash,
		nil,
		uc,
		1755000000,
	)
	block.Finalized = true
	record := &models.AggregatorRecord{
		Version: 2,
		StateID: req.StateID,
		CertificationData: models.CertificationData{
			OwnerPredicate:  req.CertificationData.OwnerPredicate,
			SourceStateHash: req.CertificationData.SourceStateHash,
			TransactionHash: req.CertificationData.TransactionHash,
			ExpiresAt:       req.CertificationData.ExpiresAt,
			Witness:         req.CertificationData.Witness,
		},
		ReferenceTime: referenceTime,
		BlockNumber:   api.NewBigIntFromUint64(9),
		LeafIndex:     api.NewBigIntFromUint64(0),
		CreatedAt:     api.Now(),
	}

	blockStorage := &testBlockStorage{latestByRoot: map[string]*models.Block{rootHash.String(): block}}
	recordStorage := &testAggregatorRecordStorage{
		byStateID: map[string]*models.AggregatorRecord{req.StateID.String(): record},
	}
	shardingCfg := config.ShardingConfig{Mode: config.ShardingModeBFTShard}
	service := &AggregatorService{
		config: &config.Config{
			Sharding: shardingCfg,
		},
		logger:  log,
		storage: &testStorage{blockStorage: blockStorage, recordStorage: recordStorage},
		roundManager: &stubRoundManager{
			smt:          smt.NewThreadSafeSMT(tree),
			cachedRoot:   rootHash,
			cachedBlock:  block,
			cachedRecord: record,
		},
		certificationRequestValidator: signing.NewCertificationRequestValidator(shardingCfg, bfttypes.ShardID{}),
	}

	resp, err := service.GetInclusionProofV2(ctx, &api.GetInclusionProofRequestV2{StateID: req.StateID})
	require.NoError(t, err)
	require.Equal(t, uint64(9), resp.BlockNumber)
	validateInclusionProof(t, resp.InclusionProof, req)
	require.Equal(t, 0, blockStorage.latestByRootHashCalls, "cache hit should not look up block metadata in Mongo")
	require.Equal(t, 0, recordStorage.getByStateIDCalls, "cache hit should not look up aggregator record in Mongo")
}

func TestGetInclusionProofPublishedViewReturnsEmptyBeforeRecordRootIsPublished(t *testing.T) {
	ctx := context.Background()
	log, err := logger.New("error", "text", "stdout", false)
	require.NoError(t, err)

	req := createTestCertificationRequests(t, 1)[0]
	publishedRoot := api.HexBytes(make([]byte, api.SiblingSize))
	publishedRoot[0] = 1
	block := models.NewBlock(
		api.NewBigIntFromUint64(9),
		"test-chain",
		0,
		"v",
		"f",
		publishedRoot,
		nil,
		testChildProofUC(t, 9, publishedRoot),
		1755000000,
	)
	block.Finalized = true
	backend := &publishedProofBackend{
		root:    publishedRoot,
		certErr: smtbackend.ErrPublishedProofLeafNotFound,
	}
	blockStorage := &testBlockStorage{latestByRoot: map[string]*models.Block{
		publishedRoot.String(): block,
	}}
	recordStorage := &testAggregatorRecordStorage{}
	shardingCfg := config.ShardingConfig{Mode: config.ShardingModeBFTShard}
	service := &AggregatorService{
		config: &config.Config{
			Sharding: shardingCfg,
		},
		logger: log,
		storage: &testStorage{
			blockStorage:  blockStorage,
			recordStorage: recordStorage,
		},
		roundManager: &stubRoundManager{
			backend:     backend,
			cachedRoot:  publishedRoot,
			cachedBlock: block,
		},
		certificationRequestValidator: signing.NewCertificationRequestValidator(shardingCfg, bfttypes.ShardID{}),
	}

	resp, err := service.GetInclusionProofV2(ctx, &api.GetInclusionProofRequestV2{StateID: req.StateID})
	require.NoError(t, err)
	require.Equal(t, uint64(9), resp.BlockNumber)
	require.Nil(t, resp.InclusionProof.CertificationData)
	require.Nil(t, resp.InclusionProof.CertificateBytes)
	require.Equal(t, 1, backend.publishedRootCalls)
	require.Equal(t, 1, backend.certCalls, "not-ready proof should be decided by the published root before Mongo lookups")
	require.Equal(t, 0, blockStorage.latestByRootHashCalls, "cached published block should avoid Mongo block lookup")
	require.Equal(t, 0, recordStorage.getByStateIDCalls, "missing leaf must not trigger Mongo record lookup")
}

func TestGetHealthStatusPublishedProofFollowerNotReadyDuringInitialDiskSync(t *testing.T) {
	ctx := context.Background()
	log, err := logger.New("error", "text", "stdout", false)
	require.NoError(t, err)

	latestRoot := api.HexBytes(make([]byte, api.SiblingSize))
	latestRoot[0] = 9
	latestBlock := models.NewBlock(
		api.NewBigIntFromUint64(9),
		"test-chain",
		0,
		"v",
		"f",
		latestRoot,
		nil,
		testChildProofUC(t, 9, latestRoot),
		1755000000,
	)
	latestBlock.Finalized = true
	backend := &publishedProofBackend{
		root: make([]byte, api.SiblingSize),
		committedState: smtbackend.CommittedState{
			RootHash: make([]byte, api.SiblingSize),
		},
		certErr: smtbackend.ErrPublishedProofLeafNotFound,
	}
	shardingCfg := config.ShardingConfig{Mode: config.ShardingModeBFTShard}
	service := &AggregatorService{
		config: &config.Config{
			HA:       config.HAConfig{Enabled: true, ServerID: "follower-1"},
			Sharding: shardingCfg,
		},
		logger:          log,
		commitmentQueue: &recordingCommitmentQueue{},
		storage: &testStorage{
			blockStorage: &testBlockStorage{latest: latestBlock},
		},
		roundManager:   &stubRoundManager{backend: backend},
		leaderSelector: &staticLeaderSelector{leader: false},
	}

	status, err := service.GetHealthStatus(ctx)
	require.NoError(t, err)
	require.Equal(t, api.HealthStatusUnhealthy, status.Status)
	require.Equal(t, api.HealthRoleFollower, status.Role)
	require.Equal(t, "false", status.Details["ready"])
	require.Equal(t, "disk_smt_initial_sync", status.Details["ready_reason"])
}

func TestGetHealthStatusPublishedProofFollowerReadyAfterInitialDiskSync(t *testing.T) {
	ctx := context.Background()
	log, err := logger.New("error", "text", "stdout", false)
	require.NoError(t, err)

	latestRoot := api.HexBytes(make([]byte, api.SiblingSize))
	latestRoot[0] = 9
	latestBlock := models.NewBlock(
		api.NewBigIntFromUint64(9),
		"test-chain",
		0,
		"v",
		"f",
		latestRoot,
		nil,
		testChildProofUC(t, 9, latestRoot),
		1755000000,
	)
	latestBlock.Finalized = true
	backend := &publishedProofBackend{
		root: latestRoot,
		committedState: smtbackend.CommittedState{
			BlockNumber: latestBlock.Index,
			RootHash:    latestRoot,
		},
	}
	shardingCfg := config.ShardingConfig{Mode: config.ShardingModeBFTShard}
	service := &AggregatorService{
		config: &config.Config{
			HA:       config.HAConfig{Enabled: true, ServerID: "follower-1"},
			Sharding: shardingCfg,
		},
		logger:          log,
		commitmentQueue: &recordingCommitmentQueue{},
		storage: &testStorage{
			blockStorage: &testBlockStorage{latest: latestBlock},
		},
		roundManager:   &stubRoundManager{backend: backend},
		leaderSelector: &staticLeaderSelector{leader: false},
	}

	status, err := service.GetHealthStatus(ctx)
	require.NoError(t, err)
	require.Equal(t, api.HealthStatusOk, status.Status)
	require.Equal(t, api.HealthRoleFollower, status.Role)
	require.Empty(t, status.Details["ready"])
	require.Empty(t, status.Details["ready_reason"])
}

func TestGetInclusionProofPublishedViewRootChangeReturnsEmpty(t *testing.T) {
	ctx := context.Background()
	log, err := logger.New("error", "text", "stdout", false)
	require.NoError(t, err)

	req := createTestCertificationRequests(t, 1)[0]
	publishedRoot := api.HexBytes(make([]byte, api.SiblingSize))
	publishedRoot[0] = 2
	block := models.NewBlock(
		api.NewBigIntFromUint64(9),
		"test-chain",
		0,
		"v",
		"f",
		publishedRoot,
		nil,
		testChildProofUC(t, 9, publishedRoot),
		1755000000,
	)
	block.Finalized = true
	record := &models.AggregatorRecord{
		Version:     2,
		StateID:     req.StateID,
		BlockNumber: api.NewBigIntFromUint64(9),
	}
	backend := &publishedProofBackend{
		root:    publishedRoot,
		certErr: smtbackend.ErrPublishedProofRootChanged,
	}
	shardingCfg := config.ShardingConfig{Mode: config.ShardingModeBFTShard}
	service := &AggregatorService{
		config: &config.Config{
			Sharding: shardingCfg,
		},
		logger:  log,
		storage: &testStorage{},
		roundManager: &stubRoundManager{
			backend:      backend,
			cachedRoot:   publishedRoot,
			cachedBlock:  block,
			cachedRecord: record,
		},
		certificationRequestValidator: signing.NewCertificationRequestValidator(shardingCfg, bfttypes.ShardID{}),
	}

	resp, err := service.GetInclusionProofV2(ctx, &api.GetInclusionProofRequestV2{StateID: req.StateID})
	require.NoError(t, err)
	require.Equal(t, uint64(9), resp.BlockNumber)
	require.Nil(t, resp.InclusionProof.CertificationData)
	require.Nil(t, resp.InclusionProof.CertificateBytes)
	require.Equal(t, 1, backend.certCalls)
}

func TestGetInclusionProofUsesPrecomputedProofResponse(t *testing.T) {
	ctx := context.Background()
	log, err := logger.New("error", "text", "stdout", false)
	require.NoError(t, err)

	req := createTestCertificationRequests(t, 1)[0]
	expected := &api.GetInclusionProofResponseV2{
		BlockNumber: 42,
		InclusionProof: &api.InclusionProofV2{
			CertificationData:  &req.CertificationData,
			CertificateBytes:   []byte{1, 2, 3},
			UnicityCertificate: []byte{4, 5, 6},
		},
	}
	backend := &precomputedProofBackend{
		countingSMTBackend: countingSMTBackend{},
		stateID:            req.StateID,
		response:           expected,
	}
	shardingCfg := config.ShardingConfig{Mode: config.ShardingModeBFTShard}
	service := &AggregatorService{
		config: &config.Config{
			SMT:      config.SMTConfig{PrecomputeProofs: true},
			Sharding: shardingCfg,
		},
		logger:                        log,
		storage:                       &testStorage{},
		roundManager:                  &stubRoundManager{backend: backend},
		certificationRequestValidator: signing.NewCertificationRequestValidator(shardingCfg, bfttypes.ShardID{}),
	}

	resp, err := service.GetInclusionProofV2(ctx, &api.GetInclusionProofRequestV2{StateID: req.StateID})
	require.NoError(t, err)
	require.Equal(t, expected, resp)
	require.Equal(t, 1, backend.precomputedCalls)
	require.Equal(t, 1, backend.calls, "fast path should only check SMT key length")
}

type stubRoundManager struct {
	smt           *smt.ThreadSafeSMT
	backend       smtbackend.Backend
	cachedRoot    api.HexBytes
	cachedBlock   *models.Block
	cachedRecord  *models.AggregatorRecord
	referenceTime uint64
	status        *proofstatus.Tracker
}

func (s *stubRoundManager) tracker() *proofstatus.Tracker {
	if s.status == nil {
		s.status = proofstatus.New(proofstatus.Config{})
	}
	return s.status
}

func (s *stubRoundManager) BeginRequestAdmission(id api.StateID, deadline uint64) (bool, func(uint64)) {
	return s.tracker().BeginAdmission(id, deadline)
}
func (s *stubRoundManager) ProofStatus(id api.StateID) api.ProofStatus {
	return s.tracker().Status(id)
}

func (s *stubRoundManager) Start(context.Context) error    { return nil }
func (s *stubRoundManager) Stop(context.Context) error     { return nil }
func (s *stubRoundManager) Activate(context.Context) error { return nil }
func (s *stubRoundManager) Deactivate(context.Context) error {
	return nil
}
func (s *stubRoundManager) GetSMT() *smt.ThreadSafeSMT { return s.smt }
func (s *stubRoundManager) GetSMTBackend() smtbackend.Backend {
	if s.backend != nil {
		return s.backend
	}
	if s.smt == nil {
		return nil
	}
	return smtbackend.NewMemoryBackend(s.smt)
}
func (s *stubRoundManager) CheckParentHealth(context.Context) error { return nil }
func (s *stubRoundManager) FinalizationReadLock() func()            { return func() {} }
func (s *stubRoundManager) GetKnownNotReadyBlock(api.StateID) (*models.Block, bool) {
	return nil, false
}
func (s *stubRoundManager) GetProofReadyBlockByRoot(rootHash api.HexBytes) (*models.Block, bool) {
	if s.cachedBlock == nil || s.cachedRoot.String() != rootHash.String() {
		return nil, false
	}
	return s.cachedBlock, true
}
func (s *stubRoundManager) GetCachedProofMetadata(stateID api.StateID, rootHash api.HexBytes) (*models.Block, *models.AggregatorRecord, bool) {
	if s.cachedBlock == nil || s.cachedRecord == nil {
		return nil, nil, false
	}
	if s.cachedRoot.String() != rootHash.String() || s.cachedRecord.StateID.String() != stateID.String() {
		return nil, nil, false
	}
	return s.cachedBlock, s.cachedRecord, true
}
func (s *stubRoundManager) GetProofCacheStats() (pending int, records int, blocks int) {
	return 0, 0, 0
}

func (s *stubRoundManager) CurrentReferenceTime() uint64 { return s.referenceTime }

type countingSMTBackend struct {
	calls int
}

func (b *countingSMTBackend) touch() {
	b.calls++
}

func (b *countingSMTBackend) KeyLength() int {
	b.touch()
	return api.StateTreeKeyLengthBits
}

func (b *countingSMTBackend) RootHashRaw(context.Context) ([]byte, error) {
	b.touch()
	return make([]byte, api.StateTreeKeyLengthBytes), nil
}

func (b *countingSMTBackend) CommittedState(context.Context) (smtbackend.CommittedState, error) {
	b.touch()
	return smtbackend.CommittedState{}, nil
}

func (b *countingSMTBackend) CreateSnapshot(context.Context) (smtbackend.Snapshot, error) {
	b.touch()
	return nil, nil
}

func (b *countingSMTBackend) GetInclusionCert(context.Context, []byte) (*api.InclusionCert, error) {
	b.touch()
	return nil, nil
}

func (b *countingSMTBackend) Stats(context.Context) smtbackend.BackendStats {
	b.touch()
	return smtbackend.BackendStats{}
}

func (b *countingSMTBackend) Close() error {
	b.touch()
	return nil
}

type precomputedProofBackend struct {
	countingSMTBackend
	stateID          api.StateID
	response         *api.GetInclusionProofResponseV2
	precomputedCalls int
}

func (b *precomputedProofBackend) GetPrecomputedProofResponse(_ context.Context, stateID api.StateID) (*api.GetInclusionProofResponseV2, bool, error) {
	b.precomputedCalls++
	if b.stateID.String() != stateID.String() {
		return nil, false, nil
	}
	return b.response, true, nil
}

type publishedProofBackend struct {
	countingSMTBackend
	root               []byte
	committedState     smtbackend.CommittedState
	cert               *api.InclusionCert
	certErr            error
	publishedRootCalls int
	certCalls          int
}

func (b *publishedProofBackend) PublishedRoot(context.Context) ([]byte, error) {
	b.publishedRootCalls++
	return append([]byte(nil), b.root...), nil
}

func (b *publishedProofBackend) CommittedState(context.Context) (smtbackend.CommittedState, error) {
	b.touch()
	return b.committedState, nil
}

func (b *publishedProofBackend) GetPublishedInclusionCertAtRoot(_ context.Context, expectedRoot []byte, _ []byte) (*api.InclusionCert, error) {
	b.certCalls++
	if !bytes.Equal(expectedRoot, b.root) {
		return nil, smtbackend.ErrPublishedProofRootChanged
	}
	if b.certErr != nil {
		return nil, b.certErr
	}
	return b.cert, nil
}

type recordingCommitmentQueue struct {
	stored []*models.CertificationRequest
}

func (q *recordingCommitmentQueue) Store(_ context.Context, certificationRequest *models.CertificationRequest) error {
	q.stored = append(q.stored, certificationRequest)
	return nil
}

func (q *recordingCommitmentQueue) GetByStateID(context.Context, api.StateID) (*models.CertificationRequest, error) {
	return nil, nil
}

func (q *recordingCommitmentQueue) GetUnprocessedBatch(context.Context, int) ([]*models.CertificationRequest, error) {
	return nil, nil
}

func (q *recordingCommitmentQueue) GetUnprocessedBatchWithCursor(context.Context, string, int) ([]*models.CertificationRequest, string, error) {
	return nil, "", nil
}

func (q *recordingCommitmentQueue) StreamCertificationRequests(context.Context, chan<- *models.CertificationRequest) error {
	return nil
}

func (q *recordingCommitmentQueue) MarkProcessed(context.Context, []interfaces.CertificationRequestAck) error {
	return nil
}

func (q *recordingCommitmentQueue) Discard(context.Context, []*models.CertificationRequest) ([]*models.CertificationRequest, error) {
	return nil, nil
}

func (q *recordingCommitmentQueue) Delete(context.Context, []api.StateID) error {
	return nil
}

func (q *recordingCommitmentQueue) Count(context.Context) (int64, error) {
	return int64(len(q.stored)), nil
}

func (q *recordingCommitmentQueue) CountUnprocessed(context.Context) (int64, error) {
	return int64(len(q.stored)), nil
}

func (q *recordingCommitmentQueue) GetAllPending(context.Context) ([]*models.CertificationRequest, error) {
	return nil, nil
}

func (q *recordingCommitmentQueue) GetByStateIDs(context.Context, []api.StateID) (map[string]*models.CertificationRequest, error) {
	return nil, nil
}

func (q *recordingCommitmentQueue) Initialize(context.Context) error {
	return nil
}

func (q *recordingCommitmentQueue) Close(context.Context) error {
	return nil
}

func newAggregatorServiceForTest(t *testing.T, shardingCfg config.ShardingConfig, baseTree *smt.SparseMerkleTree) *AggregatorService {
	t.Helper()
	log, err := logger.New("error", "text", "stdout", false)
	require.NoError(t, err)

	var tsmt *smt.ThreadSafeSMT
	if baseTree != nil {
		tsmt = smt.NewThreadSafeSMT(baseTree)
	}

	return &AggregatorService{
		config:                        &config.Config{Sharding: shardingCfg},
		logger:                        log,
		roundManager:                  &stubRoundManager{smt: tsmt},
		certificationRequestValidator: signing.NewCertificationRequestValidator(shardingCfg, bfttypes.ShardID{}),
	}
}

type testStorage struct {
	blockStorage  interfaces.BlockStorage
	recordStorage interfaces.AggregatorRecordStorage
}

func (s *testStorage) AggregatorRecordStorage() interfaces.AggregatorRecordStorage {
	return s.recordStorage
}
func (s *testStorage) BlockStorage() interfaces.BlockStorage           { return s.blockStorage }
func (s *testStorage) SmtStorage() interfaces.SmtStorage               { return nil }
func (s *testStorage) LeadershipStorage() interfaces.LeadershipStorage { return nil }
func (s *testStorage) TrustBaseStorage() interfaces.TrustBaseStorage   { return nil }
func (s *testStorage) Initialize(context.Context) error                { return nil }
func (s *testStorage) Ping(context.Context) error                      { return nil }
func (s *testStorage) Close(context.Context) error                     { return nil }
func (s *testStorage) WithTransaction(ctx context.Context, fn func(context.Context) error) error {
	return fn(ctx)
}

type testBlockStorage struct {
	latestByRoot          map[string]*models.Block
	latest                *models.Block
	latestByRootHashCalls int
}

func (s *testBlockStorage) Store(context.Context, *models.Block) error { return nil }
func (s *testBlockStorage) GetByNumber(context.Context, *api.BigInt) (*models.Block, error) {
	return nil, nil
}
func (s *testBlockStorage) GetLatest(context.Context) (*models.Block, error)     { return s.latest, nil }
func (s *testBlockStorage) GetLatestNumber(context.Context) (*api.BigInt, error) { return nil, nil }
func (s *testBlockStorage) Count(context.Context) (int64, error)                 { return 0, nil }
func (s *testBlockStorage) GetFinalizedPage(context.Context, *api.BigInt, *api.BigInt, int) ([]*models.Block, error) {
	return nil, nil
}
func (s *testBlockStorage) GetNextFinalizedAfter(context.Context, *api.BigInt, *api.BigInt) (*models.Block, error) {
	return nil, nil
}
func (s *testBlockStorage) SetFinalized(context.Context, *api.BigInt, bool) error { return nil }
func (s *testBlockStorage) GetUnfinalized(context.Context) ([]*models.Block, error) {
	return nil, nil
}
func (s *testBlockStorage) GetLatestByRootHash(ctx context.Context, rootHash api.HexBytes) (*models.Block, error) {
	if s == nil {
		return nil, nil
	}
	s.latestByRootHashCalls++
	return s.latestByRoot[rootHash.String()], nil
}

type testAggregatorRecordStorage struct {
	byStateID         map[string]*models.AggregatorRecord
	getByStateIDCalls int
}

func (s *testAggregatorRecordStorage) Store(context.Context, *models.AggregatorRecord) error {
	return nil
}
func (s *testAggregatorRecordStorage) StoreBatch(context.Context, []*models.AggregatorRecord) error {
	return nil
}
func (s *testAggregatorRecordStorage) GetByBlockNumber(context.Context, *api.BigInt) ([]*models.AggregatorRecord, error) {
	return nil, nil
}
func (s *testAggregatorRecordStorage) Count(context.Context) (int64, error)          { return 0, nil }
func (s *testAggregatorRecordStorage) EstimatedCount(context.Context) (int64, error) { return 0, nil }
func (s *testAggregatorRecordStorage) GetExistingStateIDs(context.Context, []string) (map[string]bool, error) {
	return nil, nil
}
func (s *testAggregatorRecordStorage) GetByStateID(ctx context.Context, stateID api.StateID) (*models.AggregatorRecord, error) {
	if s == nil {
		return nil, nil
	}
	s.getByStateIDCalls++
	return s.byStateID[stateID.String()], nil
}

func testChildProofUC(t *testing.T, roundNumber uint64, rootHash []byte) api.HexBytes {
	t.Helper()
	uc := bfttypes.UnicityCertificate{
		InputRecord: &bfttypes.InputRecord{
			RoundNumber: roundNumber,
			Hash:        bfthex.Bytes(rootHash),
		},
		UnicitySeal: &bfttypes.UnicitySeal{
			RootChainRoundNumber: roundNumber,
		},
	}
	ucBytes, err := bfttypes.Cbor.Marshal(uc)
	require.NoError(t, err)
	return api.NewHexBytes(ucBytes)
}

// ptr returns a pointer to v, for the optional request deadline.
func ptr(v uint64) *uint64 { return &v }

// firstStoreRaceQueue makes the first Store wait until the second one has completed, then fail
// with the error the given store reports: the interleaving of two identical submissions in
// which the first copy's insert loses to the second.
type firstStoreRaceQueue struct {
	recordingCommitmentQueue
	mu       sync.Mutex
	calls    int
	entered  chan struct{}
	release  chan struct{}
	firstErr error
	// existing is what GetByStateID reports for the row the duplicate key collided with.
	existing *models.CertificationRequest
}

func (q *firstStoreRaceQueue) GetByStateID(context.Context, api.StateID) (*models.CertificationRequest, error) {
	return q.existing, nil
}

func (q *firstStoreRaceQueue) Store(ctx context.Context, r *models.CertificationRequest) error {
	q.mu.Lock()
	q.calls++
	first := q.calls == 1
	q.mu.Unlock()
	if first {
		close(q.entered)
		<-q.release
		return q.firstErr
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.recordingCommitmentQueue.Store(ctx, r)
}

// A store failure which means "the request is (or will be) queued" must not clear the pending
// mark: the first of two identical submissions loses its insert to the second, and the request
// stays queued, so the hint has to stay pending until a round pulls it.
func TestCertificationRequestKeepsPendingMarkWhenAnotherCopyIsQueued(t *testing.T) {
	for name, storeErr := range map[string]error{
		"duplicate key":       fmt.Errorf("failed to store commitment: %w", interfaces.ErrDuplicateKey),
		"failed insert":       fmt.Errorf("store failed"),
		"caller gave up late": fmt.Errorf("%w: %w", interfaces.ErrStoreInFlight, context.Canceled),
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			log, err := logger.New("error", "text", "stdout", false)
			require.NoError(t, err)
			queue := &firstStoreRaceQueue{entered: make(chan struct{}), release: make(chan struct{}), firstErr: storeErr}
			queue.existing = &models.CertificationRequest{} // the other copy's row, still unprocessed
			shardingCfg := config.ShardingConfig{Mode: config.ShardingModeBFTShard}
			rm := &stubRoundManager{referenceTime: 1}
			service := &AggregatorService{
				config:                        &config.Config{Processing: config.ProcessingConfig{SkipDuplicateCheck: true}, Sharding: shardingCfg},
				logger:                        log,
				commitmentQueue:               queue,
				roundManager:                  rm,
				certificationRequestValidator: signing.NewCertificationRequestValidator(shardingCfg, bfttypes.ShardID{}),
			}
			req := createTestCertificationRequests(t, 1)[0]

			firstDone := make(chan error, 1)
			go func() { _, err := service.CertificationRequest(ctx, req); firstDone <- err }()
			<-queue.entered // the first copy marked the state and is inside Store
			resp, err := service.CertificationRequest(ctx, req)
			require.NoError(t, err)
			require.Equal(t, "SUCCESS", resp.Status)
			close(queue.release)
			require.ErrorIs(t, <-firstDone, storeErr, "the failure is still reported to the first caller")

			require.Len(t, queue.stored, 1)
			require.Equal(t, api.ProofStatusPending, rm.ProofStatus(req.StateID), "the request is queued, the hint must stay pending")
		})
	}
}

func TestMongoRetryUsesAdmittedDeadline(t *testing.T) {
	ctx := t.Context()
	storage := testutil.SetupTestStorage(t, config.Config{Database: config.DatabaseConfig{ConnectTimeout: 30 * time.Second}})
	queue := storage.CommitmentQueue()
	log, err := logger.New("error", "text", "stdout", false)
	require.NoError(t, err)
	shardingCfg := config.ShardingConfig{Mode: config.ShardingModeBFTShard}
	rm := &stubRoundManager{}
	rm.tracker().SetReferenceTime(rm.CurrentReferenceTime)
	service := &AggregatorService{
		config: &config.Config{Processing: config.ProcessingConfig{
			SkipDuplicateCheck: true, DefaultRequestTTL: 100 * time.Second,
		}, Sharding: shardingCfg},
		logger: log, commitmentQueue: queue, roundManager: rm,
		certificationRequestValidator: signing.NewCertificationRequestValidator(shardingCfg, bfttypes.ShardID{}),
	}

	for _, reopen := range []bool{false, true} {
		t.Run(fmt.Sprintf("reopen=%t", reopen), func(t *testing.T) {
			req := createTestCertificationRequests(t, 1)[0]
			req.CertificationData.ExpiresAt = nil
			rm.referenceTime = 1000
			resp, err := service.CertificationRequest(ctx, req)
			require.NoError(t, err)
			require.Equal(t, "SUCCESS", resp.Status)
			original, err := queue.GetByStateID(ctx, req.StateID)
			require.NoError(t, err)
			require.NotNil(t, original)
			require.Equal(t, uint64(1100), original.EffectiveTimeout)
			if reopen {
				require.NoError(t, queue.MarkProcessed(ctx, []interfaces.CertificationRequestAck{{StateID: req.StateID}}))
			}

			rm.referenceTime = 1050
			resp, err = service.CertificationRequest(ctx, req)
			if reopen {
				require.NoError(t, err)
				require.Equal(t, "SUCCESS", resp.Status)
			} else {
				require.ErrorIs(t, err, interfaces.ErrDuplicateKey)
			}
			require.Equal(t, api.ProofStatusPending, rm.ProofStatus(req.StateID))
			rm.referenceTime = 1100
			retired, err := queue.Discard(ctx, []*models.CertificationRequest{original})
			require.NoError(t, err)
			for _, row := range retired {
				rm.tracker().ResolveDiscard(row.StateID, row.EffectiveTimeout, true)
			}
			row, err := queue.GetByStateID(ctx, req.StateID)
			require.NoError(t, err)
			if reopen {
				require.Empty(t, retired)
				require.NotNil(t, row)
				require.Equal(t, uint64(1150), row.EffectiveTimeout)
				require.Equal(t, api.ProofStatusPending, rm.ProofStatus(req.StateID))
				rm.referenceTime = 1150
			} else {
				require.Len(t, retired, 1)
				require.Nil(t, row)
			}
			require.Equal(t, api.ProofStatusExpired, rm.ProofStatus(req.StateID))
		})
	}

	t.Run("legacy row without a deadline", func(t *testing.T) {
		req := createTestCertificationRequests(t, 1)[0]
		req.CertificationData.ExpiresAt = nil
		data := req.CertificationData
		legacy := models.NewCertificationRequest(req.StateID, models.CertificationData{
			OwnerPredicate: data.OwnerPredicate, SourceStateHash: data.SourceStateHash,
			TransactionHash: data.TransactionHash, Witness: data.Witness,
		})
		require.NoError(t, queue.Store(ctx, legacy))
		rm.referenceTime = 1000
		_, err := service.CertificationRequest(ctx, req)
		require.ErrorIs(t, err, interfaces.ErrDuplicateKey)
		require.Equal(t, api.ProofStatusPending, rm.ProofStatus(req.StateID))

		rm.referenceTime = 1100 // only the refused submission would have expired
		row, err := queue.GetByStateID(ctx, req.StateID)
		require.NoError(t, err)
		require.NotNil(t, row)
		require.Nil(t, row.ProcessedAt)
		require.Zero(t, row.EffectiveTimeout)
		require.Nil(t, row.CertificationData.ExpiresAt)
		require.Equal(t, api.ProofStatusPending, rm.ProofStatus(req.StateID))
	})
}

// A duplicate key over a row a round already processed (and not yet deleted) queues nothing: an
// expired request resubmitted over it must not leave the hint pending for the whole TTL.
func TestCertificationRequestClearsPendingMarkOverProcessedDuplicate(t *testing.T) {
	processed := api.NewTimestamp(time.Now())
	for name, existing := range map[string]*models.CertificationRequest{
		"row processed":      {ProcessedAt: processed},
		"row already pruned": nil,
	} {
		t.Run(name, func(t *testing.T) {
			log, err := logger.New("error", "text", "stdout", false)
			require.NoError(t, err)
			dup := fmt.Errorf("failed to store commitment: %w", interfaces.ErrDuplicateKey)
			queue := &firstStoreRaceQueue{entered: make(chan struct{}), release: make(chan struct{}), firstErr: dup, existing: existing}
			close(queue.release)
			shardingCfg := config.ShardingConfig{Mode: config.ShardingModeBFTShard}
			rm := &stubRoundManager{referenceTime: 1}
			service := &AggregatorService{
				config:                        &config.Config{Processing: config.ProcessingConfig{SkipDuplicateCheck: true}, Sharding: shardingCfg},
				logger:                        log,
				commitmentQueue:               queue,
				roundManager:                  rm,
				certificationRequestValidator: signing.NewCertificationRequestValidator(shardingCfg, bfttypes.ShardID{}),
			}
			req := createTestCertificationRequests(t, 1)[0]

			_, err = service.CertificationRequest(context.Background(), req)
			require.ErrorIs(t, err, interfaces.ErrDuplicateKey)
			require.NotEqual(t, api.ProofStatusPending, rm.ProofStatus(req.StateID), "nothing is queued, the hint must not stay pending")
		})
	}
}

// The aggregator produces no no-deletion proof and says so, in both modes; there is no placeholder.
func TestGetNoDeletionProofIsNotSupported(t *testing.T) {
	for name, svc := range map[string]interface {
		GetNoDeletionProof(context.Context) (*api.GetNoDeletionProofResponse, error)
	}{
		"aggregator": &AggregatorService{},
		"parent":     &ParentAggregatorService{},
	} {
		resp, err := svc.GetNoDeletionProof(context.Background())
		require.Nil(t, resp, name)
		require.ErrorIs(t, err, api.ErrNotSupported, name)
	}
}
