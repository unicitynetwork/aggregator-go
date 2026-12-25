//go:build e2e_bft

package integration

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	bfttypes "github.com/unicitynetwork/bft-go-base/types"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/unicitynetwork/aggregator-go/internal/config"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// TestBFTParentE2E runs a parent aggregator with two children under a real bft-core root node. The
// parent has to certify round after round, also after a restart in the middle of a round, and the children have to get proofs
// through it.
func TestBFTParentE2E(t *testing.T) {
	ctx := t.Context()
	mongoURI := startMongo(ctx, t)
	redisHost, redisPort := startRedis(ctx, t)
	redisURI := fmt.Sprintf("redis://%s:%d", redisHost, redisPort)
	root := startBFTRoot(ctx, t)

	keys := generateShardKeys(t)
	shardConf := buildShardConf(t, bfttypes.ShardID{}, keys)
	uploadShardConf(t, root.restURL, shardConf)

	const parentURL = "http://localhost:9000" // the children started by startAggregator use this address
	startParent := func() *bftAggregator {
		return startBFTShardAggregator(ctx, t, bftAggregatorOpts{
			name:            "parent",
			port:            "9000",
			bftListenAddr:   "/ip4/127.0.0.1/tcp/9120",
			mongoURI:        mongoURI,
			redisHost:       redisHost,
			redisPort:       redisPort,
			redisStreamName: "commitments:bft-parent",
			shardConf:       shardConf,
			keys:            keys,
			trustBase:       root.trustBase,
			bootstrapAddr:   root.bootstrapAddr,
			mode:            config.ShardingModeParent,
		})
	}
	parent := startParent()
	defer func() { parent.stop() }()
	waitForBlock(t, parentURL, 3, 60*time.Second)

	for port, shardID := range map[string]api.ShardID{"9001": 2, "9002": 3} {
		stop := startAggregator(t, ctx, fmt.Sprintf("bft_child%d", shardID), port, mongoURI, redisURI, config.ShardingModeChild, shardID)
		defer stop()
	}
	certify := func() {
		for port, shardID := range map[string]api.ShardID{"9001": 2, "9002": 3} {
			url := "http://localhost:" + port
			request := createCommitmentForShard(t, cfgForShard(shardID))
			submitCertificationRequest(t, url, request)
			waitForValidProof(t, url, request, 60*time.Second)
		}
	}
	waitForBlock(t, "http://localhost:9001", 1, 60*time.Second)
	waitForBlock(t, "http://localhost:9002", 1, 60*time.Second)
	certify()

	parent.stop()
	parent = startParent()
	var height api.GetBlockHeightResponse
	require.NoError(t, json.Unmarshal(mustRPCCall(t, parentURL, "get_block_height", nil), &height))
	waitForBlock(t, parentURL, height.BlockNumber.Int64()+3, 60*time.Second)
	certify()

	// The parent stops after the root has certified a round with a new shard root and before the parent
	// has finalized it. A validator that refuses new shard states keeps it from finalizing the round.
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(mongoURI))
	require.NoError(t, err)
	defer client.Disconnect(ctx)
	db := client.Database("aggregator_bft_parent")
	setValidator := func(validator bson.M) {
		require.NoError(t, db.RunCommand(ctx, bson.D{{Key: "collMod", Value: "smt_nodes"}, {Key: "validator", Value: validator}}).Err())
	}
	known, err := db.Collection("smt_nodes").Distinct(ctx, "value", bson.M{})
	require.NoError(t, err)
	setValidator(bson.M{"value": bson.M{"$in": known}})
	request := createCommitmentForShard(t, cfgForShard(2))
	submitCertificationRequest(t, "http://localhost:9001", request)

	type blockRow struct {
		Index     primitive.Decimal128 `bson:"index"`
		RootHash  string               `bson:"rootHash"`
		Finalized bool                 `bson:"finalized"`
	}
	blocks := db.Collection("blocks")
	var latest, proposal blockRow
	unfinalized := func() bool { // reports the first proposal above the latest finalized block
		byIndex := func(order int) *options.FindOneOptions { return options.FindOne().SetSort(bson.M{"index": order}) }
		if blocks.FindOne(ctx, bson.M{"finalized": true}, byIndex(-1)).Decode(&latest) != nil {
			return false
		}
		return blocks.FindOne(ctx, bson.M{"finalized": false, "index": bson.M{"$gt": latest.Index}}, byIndex(1)).Decode(&proposal) == nil &&
			proposal.RootHash != latest.RootHash
	}
	require.Eventually(t, unfinalized, 60*time.Second, 50*time.Millisecond)
	time.Sleep(5 * time.Second) // the root certifies a round in about a second
	require.True(t, unfinalized(), "the round was finalized without its shard states")
	parent.stop()
	setValidator(bson.M{})

	parent = startParent()
	var recovered blockRow
	require.Eventually(t, func() bool {
		return blocks.FindOne(ctx, bson.M{"index": proposal.Index}).Decode(&recovered) == nil && recovered.Finalized
	}, 60*time.Second, 200*time.Millisecond, "the certified round is not finalized after the restart")
	require.Equal(t, proposal.RootHash, recovered.RootHash)
	waitForValidProof(t, "http://localhost:9001", request, 60*time.Second)
	certify()
}
