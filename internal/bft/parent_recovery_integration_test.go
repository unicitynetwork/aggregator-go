package bft_test

import (
	"context"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/unicitynetwork/bft-go-base/types"

	"github.com/unicitynetwork/aggregator-go/internal/bft"
	"github.com/unicitynetwork/aggregator-go/internal/config"
	"github.com/unicitynetwork/aggregator-go/internal/events"
	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/round"
	"github.com/unicitynetwork/aggregator-go/internal/smt"
	"github.com/unicitynetwork/aggregator-go/internal/testutil"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

type parentProposalStorage interface {
	CreateIndexes(context.Context) error
	StoreParentProposal(context.Context, *models.Block) error
	SetStatus(context.Context, *api.BigInt, string) error
}

// A parent stops after it has sent the proposal of round 2, which updates shard 17, and before it
// finalizes the round. After the restart it must reach the certified state with the stored shard
// updates, whether round 2 was certified in the meantime or not.
func TestRestartedParentRecoversShardUpdates(t *testing.T) {
	cfg := config.Config{
		Database: config.DatabaseConfig{Database: "test_parent_recovery"},
		Chain:    config.ChainConfig{ID: "unicity", Version: "1.0", ForkID: "test"},
		Sharding: config.ShardingConfig{Mode: config.ShardingModeParent, ShardIDLength: 4},
	}
	storage := testutil.SetupTestStorage(t, cfg)
	log, err := logger.New("warn", "json", "", false)
	require.NoError(t, err)
	blocks := storage.BlockStorage().(parentProposalStorage)

	hash := func(b byte) api.HexBytes { return append(api.HexBytes{b}, make([]byte, 31)...) }
	newTree := func() *smt.ThreadSafeSMT {
		return smt.NewThreadSafeSMT(smt.NewParentSparseMerkleTree(api.SHA256, cfg.Sharding.ShardIDLength))
	}
	rootOf := func(shards ...models.ShardRoot) api.HexBytes {
		tree := newTree()
		for _, shard := range shards {
			_, err := tree.AddLeaves([]*smt.Leaf{smt.NewLeaf(models.NewShardRootUpdate(shard.ShardID, shard.RootHash).GetPath(), shard.RootHash)})
			require.NoError(t, err)
		}
		return tree.GetRootHashRaw()
	}
	before := []models.ShardRoot{{ShardID: 16, RootHash: hash(0xA1)}, {ShardID: 17, RootHash: hash(0xB1)}}
	updated := models.ShardRoot{ShardID: 17, RootHash: hash(0xB2)}
	root1, root2 := rootOf(before...), rootOf(before[0], updated)

	for _, tc := range []struct {
		name        string
		certified   uint64 // the round of the certificate the restarted parent gets
		repeat      bool
		abandoned   bool
		noProposal  bool
		wantResent  bool
		wantBehind  bool
		forked      bool // round 1 is committed with a root other than the certified one
		wrongUpdate bool
		badShardID  bool
		wantNext    uint64 // the round started when nothing is recovered; 3 by default
		wantErr     string
	}{
		{name: "certified while down", certified: 2},
		{name: "certified while down, repeat certificate", certified: 2, repeat: true},
		{name: "certified after it was abandoned", certified: 2, abandoned: true},
		{name: "not certified yet", certified: 1, wantResent: true},
		{name: "proposal was not stored", certified: 2, noProposal: true, wantBehind: true},
		{name: "committed round has another root", certified: 1, forked: true, noProposal: true, wantBehind: true, wantNext: 2},
		{name: "uncertified proposal does not lead to its root", certified: 1, wrongUpdate: true, wantNext: 2},
		{name: "uncertified proposal has an invalid shard", certified: 1, wrongUpdate: true, badShardID: true, wantNext: 2},
		{name: "stored updates do not lead to the root", certified: 2, wrongUpdate: true, wantErr: "leads to root"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			require.NoError(t, storage.CleanAllCollections(ctx))
			require.NoError(t, blocks.CreateIndexes(ctx))

			// Round 1 is finalized with both shards, round 2 is only proposed.
			for _, shard := range before {
				key := []byte{0, 0, 0, byte(shard.ShardID)}
				require.NoError(t, storage.SmtStorage().UpsertBatch(ctx, []*models.SmtNode{models.NewSmtNode(key, shard.RootHash)}))
			}
			ref := bft.TestSealTimestamp
			one := models.NewBlock(api.NewBigIntFromUint64(1), "unicity", 0, "1.0", "test", root1, nil, []byte{1}, ref-1)
			one.Finalized, one.Status = true, models.FinalityStatusFinalized
			require.NoError(t, storage.BlockStorage().Store(ctx, one))
			two := models.NewBlock(api.NewBigIntFromUint64(2), "unicity", 0, "1.0", "test", root2, root1, nil, ref)
			two.Status, two.ProposalBaseRoot = models.FinalityStatusProposed, root1
			two.ShardRoots = []models.ShardRoot{updated}
			if tc.wrongUpdate {
				two.ShardRoots[0].RootHash = hash(0xB3)
				if tc.badShardID {
					two.ShardRoots[0].ShardID = 3 // too short for the tree
				}
			}
			if !tc.noProposal {
				require.NoError(t, blocks.StoreParentProposal(ctx, two))
			}
			if tc.abandoned {
				require.NoError(t, blocks.SetStatus(ctx, two.Index, models.FinalityStatusAbandoned))
			}

			restart := func() *parentRoundRecorder {
				tree := newTree()
				nodes, err := storage.SmtStorage().GetAll(ctx)
				require.NoError(t, err)
				for _, node := range nodes {
					_, err := tree.AddLeaves([]*smt.Leaf{smt.NewLeaf(new(big.Int).SetBytes(node.Key), node.Value)})
					require.NoError(t, err)
				}
				latest, err := storage.BlockStorage().GetLatest(ctx)
				require.NoError(t, err)
				prm, err := round.NewParentRoundManager(ctx, &cfg, log, storage, nil, events.NewEventBus(log), tree, storage.TrustBaseStorage())
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, prm.Stop(context.Background())) })
				prm.GetSMTBackend().(interface{ SetCommittedBlockNumber(*api.BigInt) }).SetCommittedBlockNumber(latest.Index)
				return &parentRoundRecorder{ParentRoundManager: prm}
			}
			parent := restart()
			root := root2
			if tc.certified == 1 {
				root = root1
			}
			if tc.forked {
				root = hash(0xC1)
			}
			if tc.wantResent {
				requests, err := bft.InitializeAndCertifyResent(t, log, parent, tc.certified, root)
				require.NoError(t, err)
				require.Len(t, requests, 1)
				require.Equal(t, []byte(root2), []byte(requests[0].InputRecord.Hash))
				require.Equal(t, ref, requests[0].InputRecord.Timestamp)
			} else {
				err := initializeParent(tc.repeat, tc.certified)(t, log, parent, root)
				if tc.wantErr != "" {
					require.ErrorContains(t, err, tc.wantErr)
					require.Empty(t, parent.started)
					return
				}
				require.NoError(t, err)
			}
			next := uint64(3)
			if tc.wantNext != 0 {
				next = tc.wantNext
			}
			require.Equal(t, []uint64{next}, parent.started)

			if tc.wrongUpdate {
				rebuilt := models.NewBlock(two.Index, "unicity", 0, "1.0", "test", hash(0xD1), root1, nil, ref)
				rebuilt.Status = models.FinalityStatusProposed
				require.NoError(t, blocks.StoreParentProposal(ctx, rebuilt), "the started round can store its proposal")
			}

			committed, height, err := parent.CommittedRoot(ctx)
			require.NoError(t, err)
			require.Equal(t, tc.wantBehind, parent.BehindCertifiedState())
			if tc.wantBehind || tc.certified == 1 && !tc.wantResent {
				require.EqualValues(t, 1, height.Uint64())
				require.Equal(t, []byte(root1), committed)
				return
			}
			require.EqualValues(t, 2, height.Uint64())
			require.Equal(t, []byte(root2), committed)
			fragment, proofRoot, err := parent.GetSMT().GetShardInclusionFragmentWithRoot(updated.ShardID)
			require.NoError(t, err)
			require.Equal(t, updated.RootHash, api.HexBytes(fragment.ShardLeafValue))
			block, err := storage.BlockStorage().GetLatestByRootHash(ctx, proofRoot)
			require.NoError(t, err)
			require.NotNil(t, block, "the block a proof of the update is served with")
			require.EqualValues(t, 2, block.Index.Uint64())
			var uc types.UnicityCertificate
			require.NoError(t, types.Cbor.Unmarshal(block.UnicityCertificate, &uc))
			require.EqualValues(t, 2, uc.GetRoundNumber())
			require.Equal(t, []byte(uc.InputRecord.PreviousHash), []byte(block.PreviousBlockHash))
			require.Equal(t, uc.InputRecord.Timestamp, block.ReferenceTime)

			// The shard states in storage are the certified ones too.
			committed, height, err = restart().CommittedRoot(ctx)
			require.NoError(t, err)
			require.EqualValues(t, 2, height.Uint64())
			require.Equal(t, []byte(root2), committed)
		})
	}
}
