package bft_test

import (
	"context"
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

// parentRoundRecorder records the rounds the certificate handler starts instead of running them, so
// the tests cover the recovery only, not the round that follows it.
type parentRoundRecorder struct {
	*round.ParentRoundManager
	started []uint64
}

func (rm *parentRoundRecorder) StartNewRound(_ context.Context, number *api.BigInt, _ uint64) error {
	rm.started = append(rm.started, number.Uint64())
	return nil
}

// A parent stores a block only when it finalizes it. When it restarts after the root certified the
// empty round 2 and before it finalized the block, storage ends at block 1 and the first certificate
// is for round 2 with the same root. Initialization must finalize round 2 from the certificate: the
// next request requires the local height to be exactly the certified round.
func TestInitializationFinalizesCertifiedEmptyParentRound(t *testing.T) {
	const ref = uint64(1755000000)
	cfg := config.Config{
		Database: config.DatabaseConfig{Database: "test_parent_empty_round"},
		Chain:    config.ChainConfig{ID: "unicity", Version: "1.0", ForkID: "test"},
		Sharding: config.ShardingConfig{Mode: config.ShardingModeParent, ShardIDLength: 4},
	}
	storage := testutil.SetupTestStorage(t, cfg)
	log, err := logger.New("warn", "json", "", false)
	require.NoError(t, err)

	otherRoot := make([]byte, 32)
	otherRoot[0] = 0xAA
	for _, tc := range []struct {
		name          string
		initialize    func(*testing.T, *logger.Logger, bft.RoundManager, []byte) error
		noHistory     bool // round 1 is the certified empty round
		storedByOther []byte
		changedRoot   bool
		wantHeight    uint64
		wantErr       string
	}{
		{name: "first certificate", initialize: initializeParent(false, 2), wantHeight: 2},
		{name: "repeat certificate", initialize: initializeParent(true, 2), wantHeight: 2},
		{name: "first round", initialize: initializeParent(false, 1), noHistory: true, wantHeight: 1},
		{name: "already stored by another node", initialize: initializeParent(false, 2), storedByOther: []byte{}, wantHeight: 2},
		{name: "another root stored", initialize: initializeParent(false, 2), storedByOther: otherRoot, wantHeight: 1, wantErr: "does not match certified root"},
		{name: "certified root changed", initialize: initializeParent(false, 2), changedRoot: true, wantHeight: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			require.NoError(t, storage.CleanAllCollections(ctx))
			// Dropping the collections drops the unique index on the block number too.
			require.NoError(t, storage.BlockStorage().(interface{ CreateIndexes(context.Context) error }).CreateIndexes(ctx))
			tree := smt.NewThreadSafeSMT(smt.NewParentSparseMerkleTree(api.SHA256, cfg.Sharding.ShardIDLength))
			root := tree.GetRootHashRaw()
			prm, err := round.NewParentRoundManager(ctx, &cfg, log, storage, nil, events.NewEventBus(log), tree, storage.TrustBaseStorage())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, prm.Stop(context.Background())) })

			store := func(number uint64, blockRoot []byte) {
				block := models.NewBlock(api.NewBigIntFromUint64(number), "unicity", 0, "1.0", "test", blockRoot, nil, []byte{1}, ref)
				block.Finalized = true
				require.NoError(t, storage.BlockStorage().Store(ctx, block))
			}
			if !tc.noHistory {
				store(1, root)
				prm.GetSMTBackend().(interface{ SetCommittedBlockNumber(*api.BigInt) }).SetCommittedBlockNumber(api.NewBigIntFromUint64(1))
			}
			if tc.storedByOther != nil {
				stored := tc.storedByOther
				if len(stored) == 0 {
					stored = root
				}
				store(2, stored)
			}

			certified := root
			if tc.changedRoot {
				certified = otherRoot
			}
			manager := &parentRoundRecorder{ParentRoundManager: prm}
			err = tc.initialize(t, log, manager, certified)
			_, height, rootErr := prm.CommittedRoot(ctx)
			require.NoError(t, rootErr)
			require.EqualValues(t, tc.wantHeight, height.Uint64())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Empty(t, manager.started)
				return
			}
			require.NoError(t, err)
			require.Len(t, manager.started, 1)

			block, err := storage.BlockStorage().GetByNumber(ctx, api.NewBigIntFromUint64(2))
			require.NoError(t, err)
			if tc.changedRoot {
				require.Nil(t, block, "a round with lost shard updates is not finalized")
				return
			}
			if tc.noHistory {
				block, err = storage.BlockStorage().GetByNumber(ctx, api.NewBigIntFromUint64(1))
				require.NoError(t, err)
			}
			require.NotNil(t, block)
			require.True(t, block.Finalized)
			require.Equal(t, root, []byte(block.RootHash))
			if tc.storedByOther != nil {
				require.Equal(t, []byte{1}, []byte(block.UnicityCertificate), "the block of the other node is kept")
				return
			}
			var uc types.UnicityCertificate
			require.NoError(t, types.Cbor.Unmarshal(block.UnicityCertificate, &uc), "the block carries the certificate of the round")
			require.Equal(t, block.Index.Uint64(), uc.GetRoundNumber())
			require.Equal(t, []byte(uc.InputRecord.PreviousHash), []byte(block.PreviousBlockHash), "the parent hash is the certified one")
		})
	}
}

func initializeParent(repeat bool, height uint64) func(*testing.T, *logger.Logger, bft.RoundManager, []byte) error {
	return func(t *testing.T, log *logger.Logger, rm bft.RoundManager, root []byte) error {
		initialize := bft.InitializeWithCapturedRequests
		if repeat {
			initialize = bft.InitializeRepeatWithCapturedRequests
		}
		_, err := initialize(t, log, rm, height, height+1, root)
		return err
	}
}
