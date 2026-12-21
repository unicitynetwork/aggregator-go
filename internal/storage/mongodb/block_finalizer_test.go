package mongodb

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

func TestCertificateFinalization(t *testing.T) {
	db, cleanup := setupBlockTestDB(t)
	defer cleanup()
	ctx := t.Context()
	bs := NewBlockStorage(db)
	require.NoError(t, bs.CreateIndexes(ctx))

	propose := func(t *testing.T, height uint64, id string) *models.Block {
		t.Helper()
		b := createTestBlock(api.NewBigIntFromUint64(height))
		b.Finalized, b.Status, b.ProposalID = false, models.FinalityStatusProposed, id
		require.NoError(t, bs.Store(ctx, b))
		return b
	}

	t.Run("late finalizer preserves the winning certificate and view", func(t *testing.T) {
		winner := propose(t, 1, "p1")
		late, err := bs.GetByNumberAnyFinalization(ctx, winner.Index)
		require.NoError(t, err)
		require.NotNil(t, late)
		winner.UnicityCertificate = api.HexBytes("winner")
		winner.PartitionView = api.HexBytes("winner-view")
		require.NoError(t, bs.SetFinalizingWithCertificate(ctx, winner))
		require.NoError(t, bs.SetFinalizedWithCertificate(ctx, winner))

		late.UnicityCertificate = api.HexBytes("late")
		require.Empty(t, late.PartitionView)
		require.NoError(t, bs.SetFinalizingWithCertificate(ctx, late))
		require.NoError(t, bs.SetFinalizedWithCertificate(ctx, late))
		got, err := bs.GetByNumber(ctx, winner.Index)
		require.NoError(t, err)
		require.NotNil(t, got)
		require.True(t, got.Finalized)
		require.Equal(t, models.FinalityStatusFinalized, got.Status)
		require.Equal(t, winner.UnicityCertificate, got.UnicityCertificate)
		require.Equal(t, winner.PartitionView, got.PartitionView)
	})

	t.Run("direct disk finalization requires the stored proposal", func(t *testing.T) {
		b := propose(t, 2, "p2")
		wrongRoot, wrongID := *b, *b
		wrongRoot.RootHash = api.HexBytes("different")
		wrongID.ProposalID = "different"
		require.Error(t, bs.SetFinalizedWithCertificate(ctx, &wrongRoot))
		require.Error(t, bs.SetFinalizedWithCertificate(ctx, &wrongID))

		b.UnicityCertificate = api.HexBytes("disk")
		require.NoError(t, bs.SetFinalizedWithCertificate(ctx, b))
		require.Error(t, bs.SetFinalizedWithCertificate(ctx, &wrongRoot))
		require.Error(t, bs.SetFinalizedWithCertificate(ctx, &wrongID))
		got, err := bs.GetByNumber(ctx, b.Index)
		require.NoError(t, err)
		require.NotNil(t, got)
		require.Equal(t, b.UnicityCertificate, got.UnicityCertificate)
	})

	t.Run("legacy and abandoned proposals", func(t *testing.T) {
		require.NoError(t, bs.SetFinalizedWithCertificate(ctx, propose(t, 3, "")))
		b := propose(t, 4, "p4")
		require.NoError(t, bs.SetStatus(ctx, b.Index, models.FinalityStatusAbandoned))
		require.Error(t, bs.SetFinalizingWithCertificate(ctx, b))
		require.Error(t, bs.SetFinalizedWithCertificate(ctx, b))
	})
}
