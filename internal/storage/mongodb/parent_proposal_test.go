package mongodb

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/storage/interfaces"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

func TestParentProposalStorage(t *testing.T) {
	db, cleanup := setupBlockTestDB(t)
	defer cleanup()
	ctx := t.Context()
	storage := NewBlockStorage(db)
	require.NoError(t, storage.CreateIndexes(ctx))

	number := api.NewBigIntFromUint64(7)
	rootA, rootB := make(api.HexBytes, 32), make(api.HexBytes, 32)
	rootA[0], rootB[0] = 1, 2
	proposal := func(root api.HexBytes, referenceTime uint64) *models.Block {
		block := models.NewBlock(number, "unicity", 0, "1.0", "test", root, nil, nil, referenceTime)
		block.Status = models.FinalityStatusProposed
		block.ShardRoots = []models.ShardRoot{{ShardID: 16, RootHash: root}}
		return block
	}
	requireStored := func(want *models.Block) {
		t.Helper()
		stored, err := storage.GetByNumberAnyFinalization(ctx, number)
		require.NoError(t, err)
		require.Equal(t, want.RootHash, stored.RootHash)
		require.Equal(t, want.ReferenceTime, stored.ReferenceTime)
		require.Equal(t, want.ShardRoots, stored.ShardRoots)
		require.Equal(t, want.Finalized, stored.Finalized)
	}

	first := proposal(rootA, 100)
	require.NoError(t, storage.StoreParentProposal(ctx, first))
	require.NoError(t, storage.StoreParentProposal(ctx, first), "a retry stores the same proposal")
	require.ErrorIs(t, storage.StoreParentProposal(ctx, proposal(rootB, 100)), interfaces.ErrDuplicateKey)
	require.ErrorIs(t, storage.StoreParentProposal(ctx, proposal(rootB, 99)), interfaces.ErrDuplicateKey)
	requireStored(first)
	newer := proposal(rootB, 101)
	require.NoError(t, storage.StoreParentProposal(ctx, newer))
	requireStored(newer)
	require.NoError(t, storage.SetStatus(ctx, number, models.FinalityStatusAbandoned))
	require.NoError(t, storage.StoreParentProposal(ctx, first), "an abandoned proposal is replaced")
	requireStored(first)

	certified := proposal(rootB, 102)
	certified.Finalized, certified.Status, certified.ShardRoots = true, models.FinalityStatusFinalized, nil
	require.NoError(t, storage.StoreFinalizedParentBlock(ctx, certified))
	requireStored(certified)
	require.ErrorIs(t, storage.StoreParentProposal(ctx, proposal(rootA, 200)), interfaces.ErrDuplicateKey)
	other := proposal(rootA, 200)
	other.Finalized, other.Status = true, models.FinalityStatusFinalized
	require.ErrorIs(t, storage.StoreFinalizedParentBlock(ctx, other), interfaces.ErrDuplicateKey)
	requireStored(certified)
	count, err := storage.Count(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
}
