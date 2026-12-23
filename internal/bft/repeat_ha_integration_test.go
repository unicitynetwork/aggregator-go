package bft_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/unicitynetwork/aggregator-go/internal/bft"
	"github.com/unicitynetwork/aggregator-go/internal/config"
	"github.com/unicitynetwork/aggregator-go/internal/events"
	"github.com/unicitynetwork/aggregator-go/internal/ha/state"
	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/round"
	"github.com/unicitynetwork/aggregator-go/internal/smt"
	smtbackend "github.com/unicitynetwork/aggregator-go/internal/smt/backend"
	"github.com/unicitynetwork/aggregator-go/internal/testutil"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

type demotingRoundManager struct {
	*round.RoundManager
	finalizing chan struct{}
	startRound func(context.Context, *api.BigInt, uint64) error
}

func (rm *demotingRoundManager) FinalizeBlockWithRetry(ctx context.Context, block *models.Block) error {
	close(rm.finalizing)
	<-ctx.Done()
	return rm.RoundManager.FinalizeBlockWithRetry(ctx, block)
}

func (rm *demotingRoundManager) StartNewRound(ctx context.Context, height *api.BigInt, referenceTime uint64) error {
	return rm.startRound(ctx, height, referenceTime)
}

func TestRepeatUCReactivationRecoversProofBeforeCollection(t *testing.T) {
	ctx := t.Context()
	cfg := config.Config{
		Database: config.DatabaseConfig{ConnectTimeout: 30 * time.Second},
		Sharding: config.ShardingConfig{Mode: config.ShardingModeStandalone},
	}
	storage := testutil.SetupTestStorage(t, cfg)
	queue := storage.CommitmentQueue()
	log, err := logger.New("warn", "text", "stdout", false)
	require.NoError(t, err)
	tree := smt.NewThreadSafeSMT(smt.NewSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits))
	backend := smtbackend.NewMemoryBackend(tree)
	rm, err := round.NewRoundManagerWithBackend(ctx, &cfg, log, queue, storage, nil,
		state.NewSyncStateTracker(), nil, events.NewEventBus(log), tree, backend, nil)
	require.NoError(t, err)

	request := testutil.CreateTestCertificationRequest(t, "repeat_after_demotion")
	request.ReferenceTime = 1000
	request.EffectiveTimeout = 1100
	require.NoError(t, queue.Store(ctx, request))

	previousRoot, err := backend.RootHashRaw(ctx)
	require.NoError(t, err)
	key, err := request.StateID.GetTreeKey()
	require.NoError(t, err)
	value, err := request.LeafValue(request.ReferenceTime)
	require.NoError(t, err)
	snapshot, err := backend.CreateSnapshot(ctx)
	require.NoError(t, err)
	leaves, err := snapshot.AddLeavesClassified(ctx, []smtbackend.LeafInput{{Key: key, Value: value}})
	require.NoError(t, err)
	require.NoError(t, leaves.ValidateAllAccepted(1))
	root, err := snapshot.RootHashRaw(ctx)
	require.NoError(t, err)
	snapshot.Discard(ctx)

	block := models.NewBlock(api.NewBigIntFromUint64(1), "unicity", 0, "1.0", "test",
		root, previousRoot, nil, request.ReferenceTime)
	block.ProposalID = "repeat-recovery"
	block.Status = models.FinalityStatusProposed
	record := models.NewAggregatorRecord(request, block.Index, api.NewBigIntFromUint64(0))
	record.ProposalID = block.ProposalID
	require.NoError(t, storage.WithTransaction(ctx, func(txCtx context.Context) error {
		if err := storage.BlockStorage().Store(txCtx, block); err != nil {
			return err
		}
		return storage.AggregatorRecordStorage().Store(txCtx, record)
	}))

	started := false
	returning := &demotingRoundManager{
		RoundManager: rm,
		finalizing:   make(chan struct{}),
		startRound: func(ctx context.Context, height *api.BigInt, referenceTime uint64) error {
			require.False(t, started)
			started = true
			require.EqualValues(t, 3, height.Uint64())
			require.Greater(t, referenceTime, request.EffectiveTimeout)

			certified, err := storage.AggregatorRecordStorage().GetByStateID(ctx, request.StateID)
			require.NoError(t, err)
			require.NotNil(t, certified, "the original certified record must be available before collection")
			require.Equal(t, block.Index, certified.BlockNumber)
			require.Equal(t, request.CertificationData.TransactionHash, certified.CertificationData.TransactionHash)
			proof, err := backend.GetInclusionCert(ctx, key)
			require.NoError(t, err)
			require.NoError(t, proof.Verify(key, value, root, api.SHA256))

			row, err := queue.GetByStateID(ctx, request.StateID)
			require.NoError(t, err)
			require.NotNil(t, row)
			require.NotNil(t, row.ProcessedAt, "recovery must acknowledge before the next collection")
			return nil
		},
	}
	require.NoError(t, bft.DeliverRepeatAfterDemotion(t, log, returning, block, returning.finalizing, 1200))
	require.True(t, started)
}
