package round

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/unicitynetwork/aggregator-go/internal/config"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/storage/interfaces"
	"github.com/unicitynetwork/aggregator-go/internal/testutil"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

func TestMongoLateFinalizingWriterPreservesFinalizedRecord(t *testing.T) {
	ctx := t.Context()
	storage := testutil.SetupTestStorage(t, config.Config{Database: config.DatabaseConfig{ConnectTimeout: 30 * time.Second}})
	queue := storage.CommitmentQueue()
	commitment := testutil.CreateTestCertificationRequest(t, "finalizing_race")
	require.NoError(t, queue.Store(ctx, commitment))

	rm := newStatusRM(t)
	rm.storage = storage
	rm.startStatusRound(t, 1, 1000)
	_, err := rm.processMiniBatch(ctx, []*models.CertificationRequest{commitment})
	require.NoError(t, err)
	root, err := rm.currentRound.Snapshot.RootHashRaw(ctx)
	require.NoError(t, err)
	block := models.NewBlock(rm.currentRound.Number, "unicity", 0, "1.0", "test", root, nil, nil, 1000)
	storeDurableProposalForCurrentRound(t, ctx, rm, block)

	// The late writer already read the proposal when its competitor
	// finalizes and acknowledges it.
	late, err := getBlockAnyFinalization(ctx, storage, block.Index)
	require.NoError(t, err)
	require.False(t, late.Finalized)
	late.UnicityCertificate = api.NewHexBytes([]byte("late"))
	block.UnicityCertificate = api.NewHexBytes([]byte("winner"))
	block.PartitionView = api.NewHexBytes([]byte("winner-view"))
	require.NoError(t, setBlockFinalizedWithCertificate(ctx, storage, block))
	require.NoError(t, queue.MarkProcessed(ctx, []interfaces.CertificationRequestAck{{StateID: commitment.StateID}}))

	require.NoError(t, setBlockFinalizingWithCertificate(ctx, storage, late))
	stored, err := storage.BlockStorage().GetByNumber(ctx, block.Index)
	require.NoError(t, err)
	require.NotNil(t, stored)
	require.Equal(t, models.FinalityStatusFinalized, stored.Status)
	require.Equal(t, block.UnicityCertificate, stored.UnicityCertificate)
	require.Equal(t, block.PartitionView, stored.PartitionView)
	record, err := storage.AggregatorRecordStorage().GetByStateID(ctx, commitment.StateID)
	require.NoError(t, err)
	require.NotNil(t, record)

	late.ProposalID = "another-proposal"
	require.ErrorContains(t, setBlockFinalizingWithCertificate(ctx, storage, late), "does not match")
}
