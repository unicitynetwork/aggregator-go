package bft_test

import (
	"bytes"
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

type successorRoundManager struct {
	*round.RoundManager
	started []*api.BigInt
}

func (rm *successorRoundManager) StartNewRound(ctx context.Context, number *api.BigInt, referenceTime uint64) error {
	rm.started = append(rm.started, number)
	return rm.RoundManager.StartNewRound(ctx, number, referenceTime)
}

func TestInitializationChecksDurableSuccessorBase(t *testing.T) {
	const ref = uint64(1755000000)
	for _, tc := range []struct {
		name         string
		wrongLink    bool
		wrongBase    bool
		legacy       bool
		noProposalID bool
		genesis      bool
		wantResume   bool
	}{
		{name: "wrong parent", wrongLink: true},
		{name: "correct link cannot hide wrong snapshot", wrongBase: true},
		{name: "legacy correct link cannot hide wrong snapshot", wrongBase: true, legacy: true},
		{name: "legacy valid successor", legacy: true, wantResume: true},
		{name: "legacy valid successor without proposal ID", legacy: true, noProposalID: true, wantResume: true},
		{name: "legacy wrong base without proposal ID", legacy: true, noProposalID: true, wrongBase: true},
		{name: "valid successor", wantResume: true},
		{name: "genesis", genesis: true, wantResume: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cfg := config.Config{
				Database:   config.DatabaseConfig{Database: "test_successor_parent"},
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
			t.Cleanup(func() { require.NoError(t, rm.Stop(context.Background())) })

			empty, err := backend.RootHashRaw(ctx)
			require.NoError(t, err)
			parent, height := empty, uint64(0)
			if !tc.genesis {
				// Finalize a real nonempty predecessor so an older snapshot is
				// distinguishable, even if its stored PreviousBlockHash is current.
				request := testutil.CreateTestCertificationRequest(t, "certified_parent")
				request.ReferenceTime = ref
				snapshot, err := backend.CreateSnapshot(ctx)
				require.NoError(t, err)
				key, err := request.StateID.GetTreeKey()
				require.NoError(t, err)
				value, err := request.LeafValue(ref)
				require.NoError(t, err)
				applied, err := snapshot.AddLeavesClassified(ctx, []smtbackend.LeafInput{{Key: key, Value: value}})
				require.NoError(t, err)
				require.NoError(t, applied.ValidateAllAccepted(1))
				parent = applied.CandidateRoot
				snapshot.Discard(ctx)
				height = 1
				block := models.NewBlock(api.NewBigIntFromUint64(height), "unicity", 0, "1.0", "test", parent, nil, nil, ref)
				block.Status = models.FinalityStatusProposed
				block.ProposalID = "certified-parent"
				record := models.NewAggregatorRecord(request, block.Index, api.NewBigIntFromUint64(0))
				record.ProposalID = block.ProposalID
				require.NoError(t, storage.BlockStorage().Store(ctx, block))
				require.NoError(t, storage.AggregatorRecordStorage().Store(ctx, record))
				recovered, err := rm.FinalizeCertifiedProposal(ctx, block.Index, block.RootHash, []byte{1}, nil)
				require.NoError(t, err)
				require.True(t, recovered)
			}

			// A stored successor with real leaves applied either to the certified
			// tree or to the earlier empty tree. Only the latter is invalid.
			base := parent
			proposalBackend := backend
			if tc.wrongBase {
				base = empty
				proposalBackend = smtbackend.NewMemoryBackend(smt.NewThreadSafeSMT(smt.NewSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits)))
			}
			snapshot, err := proposalBackend.CreateSnapshot(ctx)
			require.NoError(t, err)
			request := testutil.CreateTestCertificationRequest(t, "successor")
			request.ReferenceTime = ref
			key, err := request.StateID.GetTreeKey()
			require.NoError(t, err)
			value, err := request.LeafValue(ref)
			require.NoError(t, err)
			applied, err := snapshot.AddLeavesClassified(ctx, []smtbackend.LeafInput{{Key: key, Value: value}})
			require.NoError(t, err)
			require.NoError(t, applied.ValidateAllAccepted(1))
			snapshot.Discard(ctx)
			prev := parent
			if tc.wrongLink || tc.genesis {
				prev = nil
			}
			block := models.NewBlock(api.NewBigIntFromUint64(height+1), "unicity", 0, "1.0", "test", applied.CandidateRoot, prev, nil, ref)
			block.Status = models.FinalityStatusProposed
			if !tc.noProposalID {
				block.ProposalID = "stored-successor"
			}
			if !tc.legacy {
				block.ProposalBaseRoot = base
			}
			record := models.NewAggregatorRecord(request, block.Index, api.NewBigIntFromUint64(0))
			record.ProposalID = block.ProposalID
			require.NoError(t, storage.BlockStorage().Store(ctx, block))
			require.NoError(t, storage.AggregatorRecordStorage().Store(ctx, record))
			// Check the stored metadata as the production loader sees it.
			loaded, found, err := rm.LoadDurableProposal(ctx, block.Index)
			require.NoError(t, err)
			require.True(t, found)
			require.True(t, bytes.Equal(block.ProposalBaseRoot, loaded.ProposalBaseRoot))

			heldRoot := parent
			if tc.genesis {
				heldRoot = nil
			}
			manager := &successorRoundManager{RoundManager: rm}
			requests, err := bft.InitializeWithCapturedRequests(t, log, manager, height, height+1, heldRoot)
			require.NoError(t, err)
			if tc.wantResume {
				require.Len(t, requests, 1)
				require.NotEmpty(t, requests[0].Signature)
				require.True(t, bytes.Equal(heldRoot, requests[0].InputRecord.PreviousHash))
				require.True(t, bytes.Equal(block.RootHash, requests[0].InputRecord.Hash))
				require.Empty(t, manager.started)
				return
			}
			require.Empty(t, requests, "an obsolete successor must never be signed and submitted")
			require.Len(t, manager.started, 1)
			require.Equal(t, block.Index, manager.started[0])
			_, found, err = rm.LoadDurableProposal(ctx, block.Index)
			require.NoError(t, err)
			require.False(t, found)
			// The same unique index can now hold the new proposal, and a delayed
			// abandonment using the old identity cannot erase its records.
			correct, err := backend.CreateSnapshot(ctx)
			require.NoError(t, err)
			correctResult, err := correct.AddLeavesClassified(ctx, []smtbackend.LeafInput{{Key: key, Value: value}})
			require.NoError(t, err)
			require.NoError(t, correctResult.ValidateAllAccepted(1))
			correct.Discard(ctx)
			replacement := *block
			replacement.ProposalID = "replacement"
			replacement.RootHash = correctResult.CandidateRoot
			replacement.PreviousBlockHash = parent
			replacement.ProposalBaseRoot = parent
			require.NoError(t, storage.BlockStorage().Store(ctx, &replacement))
			record.ProposalID = replacement.ProposalID
			require.NoError(t, storage.AggregatorRecordStorage().Store(ctx, record))
			require.ErrorContains(t, rm.AbandonDurableProposal(ctx, block), "identity")
			loaded, found, err = rm.LoadDurableProposal(ctx, block.Index)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, replacement.ProposalID, loaded.ProposalID)
			recovered, err := rm.FinalizeCertifiedProposal(ctx, replacement.Index, replacement.RootHash, []byte{2}, nil)
			require.NoError(t, err)
			require.True(t, recovered)
			proof, err := backend.GetInclusionCert(ctx, key)
			require.NoError(t, err)
			require.NoError(t, proof.Verify(key, value, replacement.RootHash, api.SHA256))
		})
	}
}

// Round 2 timed out. The process stored round 3 under the repeat seal and stopped before certification.
func TestInitializationResumesStoredProposalAfterTimeout(t *testing.T) {
	const ref = uint64(1755000000)
	ctx := t.Context()
	cfg := config.Config{
		Database:   config.DatabaseConfig{Database: "test_repeat_restart"},
		Processing: config.ProcessingConfig{CollectPhaseDuration: 100 * time.Millisecond, CommitmentStreamBufferSize: 16, MaxCommitmentsPerRound: 100},
		Sharding:   config.ShardingConfig{Mode: config.ShardingModeBFTShard},
	}
	storage := testutil.SetupTestStorage(t, cfg)
	log, err := logger.New("warn", "json", "", false)
	require.NoError(t, err)
	bus := events.NewEventBus(log)
	fatal := bus.Subscribe(events.TopicFatalError)
	tree := smt.NewThreadSafeSMT(smt.NewSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits))
	root := tree.GetRootHashRaw()
	first := models.NewBlock(api.NewBigIntFromUint64(1), "unicity", 0, "1.0", "test", root, nil, []byte{1}, ref-2)
	first.Status, first.Finalized = models.FinalityStatusFinalized, true
	require.NoError(t, storage.BlockStorage().Store(ctx, first))
	proposal := models.NewBlock(api.NewBigIntFromUint64(3), "unicity", 0, "1.0", "test", root, root, nil, ref)
	proposal.Status, proposal.ProposalID, proposal.ProposalBaseRoot = models.FinalityStatusProposed, "before-restart", root
	require.NoError(t, storage.BlockStorage().Store(ctx, proposal))

	rm, err := round.NewRoundManager(ctx, &cfg, log, storage.CommitmentQueue(), storage, nil,
		state.NewSyncStateTracker(), nil, bus, tree, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rm.Stop(context.Background())) })
	require.NoError(t, rm.Start(ctx))
	manager := &successorRoundManager{RoundManager: rm}
	requests, err := bft.InitializeRepeatWithCapturedRequests(t, log, manager, 1, 3, root)
	require.NoError(t, err)
	require.Empty(t, manager.started, "fresh collection would conflict with the stored proposal")
	require.Len(t, requests, 1)
	require.NotEmpty(t, requests[0].Signature)
	require.EqualValues(t, 3, requests[0].InputRecord.RoundNumber)
	require.Equal(t, ref, requests[0].InputRecord.Timestamp)
	require.True(t, bytes.Equal(root, requests[0].InputRecord.Hash))
	require.Empty(t, fatal)
}
