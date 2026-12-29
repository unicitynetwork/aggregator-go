//go:build e2e_bft

package integration

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	bfttypes "github.com/unicitynetwork/bft-go-base/types"

	"github.com/unicitynetwork/aggregator-go/internal/config"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// TestBFTParentE2E runs a parent aggregator with two children under a real bft-core root node. The
// parent has to certify round after round, also after a restart, and the children have to get proofs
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
}
