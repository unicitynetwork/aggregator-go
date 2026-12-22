package service

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/unicitynetwork/bft-go-base/types"

	"github.com/unicitynetwork/aggregator-go/internal/events"
	"github.com/unicitynetwork/aggregator-go/internal/ha"
	"github.com/unicitynetwork/aggregator-go/internal/ha/state"
	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/proofmaterial/prooftest"
	"github.com/unicitynetwork/aggregator-go/internal/proofpub"
	"github.com/unicitynetwork/aggregator-go/internal/proofview"
	"github.com/unicitynetwork/aggregator-go/internal/round"
	"github.com/unicitynetwork/aggregator-go/internal/smt"
	smtbackend "github.com/unicitynetwork/aggregator-go/internal/smt/backend"
	"github.com/unicitynetwork/aggregator-go/internal/testutil"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
	"github.com/unicitynetwork/aggregator-go/pkg/jsonrpc"
)

func TestSyncedFollowerRecoversLatestProofOnNextBlock(t *testing.T) {
	ctx := t.Context()
	cfg := memoryBFTShardServiceConfig("follower_next_view")
	store := testutil.SetupTestStorage(t, cfg)
	log, err := logger.New("error", "text", "stdout", false)
	require.NoError(t, err)
	newTree := func() *smt.ThreadSafeSMT {
		return smt.NewThreadSafeSMT(smt.NewSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits))
	}
	rm, err := round.NewRoundManager(ctx, &cfg, log, store.CommitmentQueue(), store, nil,
		state.NewSyncStateTracker(), nil, events.NewEventBus(log), newTree(), nil)
	require.NoError(t, err)

	tree := newTree()
	recoverBlock := func(height uint64, withView bool) (api.StateID, *prooftest.Fixture) {
		t.Helper()
		n := api.NewBigIntFromUint64(height)
		id := fmt.Sprintf("proposal-%d", height)
		c := testutil.CreateTestCertificationRequest(t, id)
		c.ReferenceTime = 1755000000 + height
		path, err := c.StateID.GetPath()
		require.NoError(t, err)
		value, err := c.LeafValue(c.ReferenceTime)
		require.NoError(t, err)
		require.NoError(t, tree.AddLeaf(path, value))
		record := models.NewAggregatorRecord(c, n, api.NewBigIntFromUint64(0))
		record.ProposalID = id
		require.NoError(t, store.AggregatorRecordStorage().Store(ctx, record))
		root := tree.GetRootHashRaw()
		block := models.NewBlock(n, "unicity", 0, "1.0", "test", root, nil, nil, c.ReferenceTime)
		block.Status, block.ProposalID = models.FinalityStatusProposed, id
		require.NoError(t, store.BlockStorage().Store(ctx, block))
		f := prooftest.New(t, 2, height, root, 80+height)
		uc, err := types.Cbor.Marshal(f.UC)
		require.NoError(t, err)
		var view api.HexBytes
		if withView {
			view = f.Raw
		}
		ok, err := rm.FinalizeCertifiedProposal(ctx, n, root, uc, view)
		require.NoError(t, err)
		require.True(t, ok)
		return c.StateID, f
	}

	id, first := recoverBlock(1, false)
	backend := smtbackend.NewMemoryBackend(newTree())
	cat, err := proofview.NewCatalog(proofview.DefaultLimits())
	require.NoError(t, err)
	defer cat.Close()
	pub := proofpub.New(cat, backend, nil, log)
	pub.SetSealVerifier(first.Verifier())
	syncer := ha.NewBlockSyncer(log, nil, store, backend, 0, time.Second, state.NewSyncStateTracker())
	syncer.SetViewPublisher(pub)
	svc := NewBatchProofService(CatalogViewSource(cat), store.AggregatorRecordStorage().(BatchRecordSource), &fakeShard{}, BatchProofConfig{})
	req := &api.GetInclusionProofsRequestV1{StateIDs: []api.StateID{id}}
	require.NoError(t, syncer.SyncToLatestBlock(ctx))
	_, unavailable := svc.GetInclusionProofsV1(ctx, req)
	requireBatchErr(t, unavailable, jsonrpc.ProofUnavailableCode, "proof_unavailable", "partition_view_unavailable")
	require.True(t, unavailable.Retryable)

	_, next := recoverBlock(2, true)
	require.NoError(t, syncer.SyncToLatestBlock(ctx))
	resp, proofErr := svc.GetInclusionProofsV1(ctx, req)
	require.Nil(t, proofErr)
	require.Len(t, resp.Proofs, 1)
	require.Equal(t, api.HexBytes(next.Raw), resp.PartitionView)
	uc, err := types.Cbor.Marshal(next.UC)
	require.NoError(t, err)
	require.EqualValues(t, uc, resp.Proofs[0].InclusionProof.UnicityCertificate)
}
