package mongodb

import (
	"context"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// The certificate writes touch only the stored proposal they were read from: never an abandoned
// row, never a row with another root or proposal, and never a finalized row turned back to
// finalizing.
func TestBlockStorage_CertificateWritesRequireTheStoredProposal(t *testing.T) {
	db, cleanup := setupBlockTestDB(t)
	defer cleanup()

	bs := NewBlockStorage(db)
	ctx := context.Background()
	require.NoError(t, bs.CreateIndexes(ctx))

	propose := func(t *testing.T, index int64, proposalID string) *models.Block {
		t.Helper()
		block := createTestBlock(api.NewBigInt(big.NewInt(index)))
		block.Finalized = false
		block.Status = models.FinalityStatusProposed
		block.ProposalID = proposalID
		require.NoError(t, bs.Store(ctx, block))
		return block
	}
	stored := func(t *testing.T, index int64) *models.Block {
		t.Helper()
		block, err := bs.GetByNumberAnyFinalization(ctx, api.NewBigInt(big.NewInt(index)))
		require.NoError(t, err)
		require.NotNil(t, block)
		return block
	}

	t.Run("matching proposal", func(t *testing.T) {
		block := propose(t, 1, "p1")
		require.NoError(t, bs.SetFinalizingWithCertificate(ctx, block))
		require.Equal(t, models.FinalityStatusFinalizing, stored(t, 1).Status)
		require.NoError(t, bs.SetFinalizedWithCertificate(ctx, block))
		require.Equal(t, models.FinalityStatusFinalized, stored(t, 1).Status)
	})

	t.Run("legacy row without a proposal ID", func(t *testing.T) {
		block := propose(t, 2, "")
		require.NoError(t, bs.SetFinalizingWithCertificate(ctx, block))
		require.Equal(t, models.FinalityStatusFinalizing, stored(t, 2).Status)
	})

	t.Run("another root or proposal", func(t *testing.T) {
		block := propose(t, 3, "p3")
		otherRoot := *block
		otherRoot.RootHash = api.HexBytes{0x01, 0x02}
		require.ErrorContains(t, bs.SetFinalizingWithCertificate(ctx, &otherRoot), "does not match")
		otherProposal := *block
		otherProposal.ProposalID = "p3-other"
		require.ErrorContains(t, bs.SetFinalizingWithCertificate(ctx, &otherProposal), "does not match")
		require.Equal(t, models.FinalityStatusProposed, stored(t, 3).Status)
	})

	t.Run("abandoned proposal", func(t *testing.T) {
		block := propose(t, 4, "p4")
		require.NoError(t, bs.SetStatus(ctx, block.Index, models.FinalityStatusAbandoned))
		require.Error(t, bs.SetFinalizingWithCertificate(ctx, block))
		require.ErrorContains(t, bs.SetFinalizedWithCertificate(ctx, block), "missing or abandoned")
		got := stored(t, 4)
		require.Equal(t, models.FinalityStatusAbandoned, got.Status)
		require.False(t, got.Finalized)
	})

	t.Run("finalized row stays finalized", func(t *testing.T) {
		block := propose(t, 5, "p5")
		block.UnicityCertificate = api.HexBytes("winner")
		require.NoError(t, bs.SetFinalizedWithCertificate(ctx, block))
		late := *block
		late.UnicityCertificate = api.HexBytes("late")
		require.NoError(t, bs.SetFinalizingWithCertificate(ctx, &late))
		got := stored(t, 5)
		require.Equal(t, models.FinalityStatusFinalized, got.Status)
		require.True(t, got.Finalized)
		require.Equal(t, api.HexBytes("winner"), got.UnicityCertificate)
	})
}
