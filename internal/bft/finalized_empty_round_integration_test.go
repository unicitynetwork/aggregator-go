package bft_test

import (
	"bytes"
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

// An empty round 2 is finalized in storage while this node's backend is still at block 1, with the
// same root: for example a previous leader finalized it after this node synced. Initialization with
// the certificate for round 2 must advance the local height to 2, so the next request passes the
// exact committed-state check: a stored successor 3 is signed, and without one round 3 starts.
func TestInitializationAdvancesHeightOfFinalizedEmptyRound(t *testing.T) {
	const ref = uint64(1755000000)
	for _, withSuccessor := range []bool{true, false} {
		name := "no stored successor"
		if withSuccessor {
			name = "stored successor"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			cfg := config.Config{
				Database:   config.DatabaseConfig{Database: "test_finalized_empty_round"},
				Processing: config.ProcessingConfig{CollectPhaseDuration: time.Hour, CommitmentStreamBufferSize: 16, MaxCommitmentsPerRound: 1000},
				Sharding:   config.ShardingConfig{Mode: config.ShardingModeBFTShard},
			}
			storage := testutil.SetupTestStorage(t, cfg)
			log, err := logger.New("warn", "json", "", false)
			require.NoError(t, err)
			tree := smt.NewThreadSafeSMT(smt.NewSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits))
			backend := smtbackend.NewMemoryBackend(tree)
			rm, err := round.NewRoundManagerWithBackend(ctx, &cfg, log, storage.CommitmentQueue(), storage, nil,
				state.NewSyncStateTracker(), nil, events.NewEventBus(log), tree, backend, nil)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, rm.Stop(t.Context())) })

			leaf := func(id string) (*models.CertificationRequest, smtbackend.LeafInput) {
				request := testutil.CreateTestCertificationRequest(t, id)
				request.ReferenceTime = ref
				key, err := request.StateID.GetTreeKey()
				require.NoError(t, err)
				value, err := request.LeafValue(ref)
				require.NoError(t, err)
				return request, smtbackend.LeafInput{Key: key, Value: value}
			}
			candidate := func(input smtbackend.LeafInput) []byte {
				snapshot, err := backend.CreateSnapshot(ctx)
				require.NoError(t, err)
				defer snapshot.Discard(ctx)
				applied, err := snapshot.AddLeavesClassified(ctx, []smtbackend.LeafInput{input})
				require.NoError(t, err)
				require.NoError(t, applied.ValidateAllAccepted(1))
				return applied.CandidateRoot
			}

			// Block 1, nonempty, finalized locally.
			request, input := leaf("block_1")
			root := candidate(input)
			first := models.NewBlock(api.NewBigIntFromUint64(1), "unicity", 0, "1.0", "test", root, nil, nil, ref)
			first.Status = models.FinalityStatusProposed
			first.ProposalID = "block-1"
			record := models.NewAggregatorRecord(request, first.Index, api.NewBigIntFromUint64(0))
			record.ProposalID = first.ProposalID
			require.NoError(t, storage.BlockStorage().Store(ctx, first))
			require.NoError(t, storage.AggregatorRecordStorage().Store(ctx, record))
			recovered, err := rm.FinalizeCertifiedProposal(ctx, first.Index, first.RootHash, []byte{1}, nil)
			require.NoError(t, err)
			require.True(t, recovered)

			// Block 2, empty, finalized in storage only.
			empty := models.NewBlock(api.NewBigIntFromUint64(2), "unicity", 0, "1.0", "test", root, root, []byte{2}, ref)
			empty.Finalized = true
			empty.Status = models.FinalityStatusFinalized
			require.NoError(t, storage.BlockStorage().Store(ctx, empty))
			_, height, err := rm.CommittedRoot(ctx)
			require.NoError(t, err)
			require.EqualValues(t, 1, height.Uint64())

			var successor *models.Block
			if withSuccessor {
				request, input := leaf("block_3")
				successor = models.NewBlock(api.NewBigIntFromUint64(3), "unicity", 0, "1.0", "test", candidate(input), root, nil, ref)
				successor.Status = models.FinalityStatusProposed
				successor.ProposalID = "block-3"
				successor.ProposalBaseRoot = root
				record := models.NewAggregatorRecord(request, successor.Index, api.NewBigIntFromUint64(0))
				record.ProposalID = successor.ProposalID
				require.NoError(t, storage.BlockStorage().Store(ctx, successor))
				require.NoError(t, storage.AggregatorRecordStorage().Store(ctx, record))
			}

			manager := &successorRoundManager{RoundManager: rm}
			requests, err := bft.InitializeWithCapturedRequests(t, log, manager, 2, 3, root)
			require.NoError(t, err)

			committedRoot, height, err := rm.CommittedRoot(ctx)
			require.NoError(t, err)
			require.EqualValues(t, 2, height.Uint64(), "the finalized empty round advances the local height")
			require.True(t, bytes.Equal(root, committedRoot))
			if withSuccessor {
				require.Len(t, requests, 1)
				require.True(t, bytes.Equal(root, requests[0].InputRecord.PreviousHash))
				require.True(t, bytes.Equal(successor.RootHash, requests[0].InputRecord.Hash))
				require.Empty(t, manager.started)
				return
			}
			require.Empty(t, requests)
			require.Len(t, manager.started, 1)
			require.EqualValues(t, 3, manager.started[0].Uint64())
		})
	}
}
