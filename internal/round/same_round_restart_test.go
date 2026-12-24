package round

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/unicitynetwork/aggregator-go/internal/config"
	"github.com/unicitynetwork/aggregator-go/internal/events"
	"github.com/unicitynetwork/aggregator-go/internal/ha/state"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/smt"
	"github.com/unicitynetwork/aggregator-go/internal/testutil"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// The real BFT client's certification request acquires the UC mutex before
// checking the round context and signing. Hold the same boundary in this test.
type ucLockClient struct {
	mu      sync.Mutex
	entered chan *models.Block
	sent    chan *models.Block
}

func (c *ucLockClient) Start(context.Context) error              { return nil }
func (c *ucLockClient) Stop()                                    {}
func (c *ucLockClient) WaitForInitialized(context.Context) error { return nil }
func (c *ucLockClient) CertificationRequest(ctx context.Context, b *models.Block) error {
	c.entered <- b
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	c.sent <- b
	return nil
}

func newSameRoundTestManager(t *testing.T, db string) (*RoundManager, *ucLockClient, <-chan events.Event) {
	t.Helper()
	cfg := config.Config{
		Database:   config.DatabaseConfig{Database: db},
		Processing: config.ProcessingConfig{CollectPhaseDuration: 100 * time.Millisecond, CommitmentStreamBufferSize: 16, MaxCommitmentsPerRound: 1000},
		Sharding:   config.ShardingConfig{Mode: config.ShardingModeBFTShard},
	}
	storage := testutil.SetupTestStorage(t, cfg)
	log := newTestLogger(t)
	bus := events.NewEventBus(log)
	rm, err := NewRoundManager(t.Context(), &cfg, log, storage.CommitmentQueue(), storage, nil, state.NewSyncStateTracker(), nil, bus,
		smt.NewThreadSafeSMT(smt.NewSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits)), nil)
	require.NoError(t, err)
	c := &ucLockClient{entered: make(chan *models.Block, 8), sent: make(chan *models.Block, 8)}
	rm.bftClient = c
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, rm.Stop(ctx))
	})
	return rm, c, bus.Subscribe(events.TopicFatalError)
}

func requireProposalAtBoundary(t *testing.T, proposals <-chan *models.Block, fatal <-chan events.Event) *models.Block {
	t.Helper()
	select {
	case b := <-proposals:
		return b
	case e := <-fatal:
		t.Fatalf("node stopped: %+v", e)
	case <-time.After(5 * time.Second):
		t.Fatal("proposal did not reach the boundary")
	}
	return nil
}

func TestSameRoundRestartWhileProposalStoredUnsent(t *testing.T) {
	for _, nonempty := range []bool{false, true} {
		name := "empty"
		if nonempty {
			name = "nonempty"
		}
		t.Run(name, func(t *testing.T) {
			rm, c, fatal := newSameRoundTestManager(t, "test_same_round_restart")
			const t1, t2 = uint64(1755000000), uint64(1755000001)
			number := api.NewBigIntFromUint64(7)
			req := testutil.CreateTestCertificationRequest(t, "same_round_restart")
			c.mu.Lock()
			locked := true
			defer func() {
				if locked {
					c.mu.Unlock()
				}
			}()
			require.NoError(t, rm.StartNewRound(t.Context(), number, t1))
			if nonempty {
				rm.commitmentStream <- req
			}
			old := requireProposalAtBoundary(t, c.entered, fatal)
			require.Equal(t, t1, old.ReferenceTime)
			// The first row exists but the UC handler has not let it sign.
			stored, found, err := rm.LoadDurableProposal(t.Context(), number)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, old.ProposalID, stored.ProposalID)
			require.NoError(t, rm.StartNewRound(t.Context(), number, t2))
			if nonempty {
				rm.commitmentStream <- req
			}
			newProposal := requireProposalAtBoundary(t, c.entered, fatal)
			require.Equal(t, t2, newProposal.ReferenceTime)
			require.NotEqual(t, old.ProposalID, newProposal.ProposalID)
			if nonempty {
				require.False(t, bytes.Equal(old.RootHash, newProposal.RootHash))
				oldRecords, err := loadAggregatorRecordsForBlockAnyFinalization(t.Context(), rm.storage, old)
				require.NoError(t, err)
				require.Empty(t, oldRecords)
				newRecords, err := loadAggregatorRecordsForBlockAnyFinalization(t.Context(), rm.storage, newProposal)
				require.NoError(t, err)
				require.Len(t, newRecords, 1)
				require.Equal(t, t2, newRecords[0].ReferenceTime)
			} else {
				require.Equal(t, old.RootHash, newProposal.RootHash)
			}
			c.mu.Unlock()
			locked = false
			require.Same(t, newProposal, requireProposalAtBoundary(t, c.sent, fatal))
			rm.roundWG.Wait()
			require.Empty(t, c.sent, "the cancelled old round never signs")
			require.Empty(t, fatal)
		})
	}
}

func TestStandaloneStubRestartWithStoredProposalAheadOfWallTime(t *testing.T) {
	ctx := t.Context()
	cfg := config.Config{
		Database:   config.DatabaseConfig{Database: "test_stub_restart"},
		Processing: config.ProcessingConfig{CollectPhaseDuration: 50 * time.Millisecond, CommitmentStreamBufferSize: 16, MaxCommitmentsPerRound: 1000},
		Sharding:   config.ShardingConfig{Mode: config.ShardingModeStandalone},
	}
	storage := testutil.SetupTestStorage(t, cfg)
	log := newTestLogger(t)
	newManager := func(cfg config.Config) (*RoundManager, <-chan events.Event) {
		t.Helper()
		bus := events.NewEventBus(log)
		tree := smt.NewThreadSafeSMT(smt.NewSparseMerkleTree(api.SHA256, api.StateTreeKeyLengthBits))
		rm, err := NewRoundManager(ctx, &cfg, log, storage.CommitmentQueue(), storage, nil, state.NewSyncStateTracker(), nil, bus, tree, nil)
		require.NoError(t, err)
		require.NoError(t, rm.Start(ctx))
		return rm, bus.Subscribe(events.TopicFatalError)
	}

	// Fast stub rounds advance the synthetic clock ahead of wall time. Pin
	// that state directly and hold certification until the first manager stops.
	number := api.NewBigIntFromUint64(1)
	ref := uint64(time.Now().Add(time.Hour).Unix())
	cfg.BFT.StubDelay = time.Hour
	first, fatal := newManager(cfg)
	roundCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	require.NoError(t, first.StartNewRound(roundCtx, number, ref))
	require.Eventually(t, func() bool {
		_, found, err := first.LoadDurableProposal(ctx, number)
		return err == nil && found
	}, 5*time.Second, 10*time.Millisecond)
	cancel()
	require.NoError(t, first.Stop(ctx))
	require.Empty(t, fatal)
	old, found, err := first.LoadDurableProposal(ctx, number)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, ref, old.ReferenceTime)
	require.Empty(t, old.UnicityCertificate)

	cfg.BFT.StubDelay = 0
	second, fatal := newManager(cfg)
	defer second.Stop(ctx)
	require.NoError(t, second.Activate(ctx))
	require.Eventually(t, func() bool {
		block, err := storage.BlockStorage().GetByNumber(ctx, number)
		return len(fatal) > 0 || (err == nil && block != nil && block.Finalized)
	}, 5*time.Second, 10*time.Millisecond)
	select {
	case event := <-fatal:
		t.Fatalf("stub restart stopped the node: %+v", event)
	default:
	}
	block, err := storage.BlockStorage().GetByNumber(ctx, number)
	require.NoError(t, err)
	require.NotNil(t, block)
	require.NotEqual(t, old.ProposalID, block.ProposalID)
	require.Equal(t, ref+1, block.ReferenceTime)
	require.NotEmpty(t, block.UnicityCertificate)
}

func TestSameRoundReplacementPreservesEligibleAndCertifiedRows(t *testing.T) {
	rm, _, _ := newSameRoundTestManager(t, "test_same_round_protected")
	const ref = uint64(1755000001)
	root, _, err := rm.CommittedRoot(t.Context())
	require.NoError(t, err)
	for i, tc := range []struct {
		name      string
		status    string
		time      uint64
		certified bool
	}{
		{name: "same time still eligible", status: models.FinalityStatusProposed, time: ref},
		{name: "newer time", status: models.FinalityStatusProposed, time: ref + 1},
		{name: "certificate held", status: models.FinalityStatusProposed, time: ref - 1, certified: true},
		{name: "finalizing", status: models.FinalityStatusFinalizing, time: ref - 1},
		{name: "finalized", status: models.FinalityStatusFinalized, time: ref - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			number := api.NewBigIntFromUint64(uint64(i + 1))
			old := models.NewBlock(number, "unicity", 0, "1.0", "test", root, nil, nil, tc.time)
			old.ProposalID = "eligible-or-certified"
			old.Status = tc.status
			old.Finalized = tc.status == models.FinalityStatusFinalized
			if tc.certified {
				old.UnicityCertificate = []byte{1}
			}
			require.NoError(t, rm.storage.BlockStorage().Store(t.Context(), old))
			record := models.NewAggregatorRecord(testutil.CreateTestCertificationRequest(t, tc.name), number, api.NewBigIntFromUint64(0))
			record.ProposalID = old.ProposalID
			require.NoError(t, rm.storage.AggregatorRecordStorage().Store(t.Context(), record))
			round := &Round{Number: number, ReferenceTime: ref, ProposalID: "new"}
			rm.currentRound = round
			newBlock := models.NewBlock(number, "unicity", 0, "1.0", "test", root, nil, nil, ref)
			newBlock.ProposalID = round.ProposalID
			require.Error(t, rm.ensureDurableProposal(t.Context(), round, newBlock))
			stored, err := getBlockAnyFinalization(t.Context(), rm.storage, number)
			require.NoError(t, err)
			require.Equal(t, old.ProposalID, stored.ProposalID)
			require.Equal(t, old.Status, stored.Status)
			require.Equal(t, old.ReferenceTime, stored.ReferenceTime)
			records, err := loadAggregatorRecordsForBlockAnyFinalization(t.Context(), rm.storage, old)
			require.NoError(t, err)
			require.Len(t, records, 1)
		})
	}
}

func TestEmptyRoundFinalizedElsewhereAdvancesHeight(t *testing.T) {
	for _, durable := range []bool{false, true} {
		name := "live"
		if durable {
			name = "durable recovery"
		}
		t.Run(name, func(t *testing.T) {
			rm, c, fatal := newSameRoundTestManager(t, "test_external_empty_finalization")
			const ref = uint64(1755000000)
			require.NoError(t, rm.StartNewRound(t.Context(), api.NewBigIntFromUint64(7), ref))
			block := requireProposalAtBoundary(t, c.sent, fatal)
			rm.roundWG.Wait()
			block.UnicityCertificate = api.NewHexBytes([]byte{1})
			require.NoError(t, setBlockFinalizedWithCertificate(t.Context(), rm.storage, block))
			_, height, err := rm.CommittedRoot(t.Context())
			require.NoError(t, err)
			require.Nil(t, height)
			if durable {
				recovered, err := rm.FinalizeCertifiedProposal(t.Context(), block.Index, block.RootHash, block.UnicityCertificate, nil)
				require.NoError(t, err)
				require.True(t, recovered)
			} else {
				require.NoError(t, rm.FinalizeBlock(t.Context(), block))
			}
			root, height, err := rm.CommittedRoot(t.Context())
			require.NoError(t, err)
			require.Equal(t, []byte(block.RootHash), root)
			require.NotNil(t, height)
			require.EqualValues(t, 7, height.Uint64())
			// Neither an older equal-root row nor a newer different-root
			// row may change the verified local committed pair.
			for _, number := range []uint64{6, 8} {
				certifiedRoot := root
				if number == 8 {
					certifiedRoot = bytes.Repeat([]byte{0x42}, api.SiblingSize)
				}
				other := models.NewBlock(api.NewBigIntFromUint64(number), "unicity", 0, "1.0", "test", certifiedRoot, nil, []byte{1}, ref)
				other.Status, other.Finalized = models.FinalityStatusFinalized, true
				require.NoError(t, rm.storage.BlockStorage().Store(t.Context(), other))
				recovered, err := rm.FinalizeCertifiedProposal(t.Context(), other.Index, other.RootHash, other.UnicityCertificate, nil)
				require.NoError(t, err)
				require.True(t, recovered)
				rootAfter, heightAfter, err := rm.CommittedRoot(t.Context())
				require.NoError(t, err)
				require.Equal(t, root, rootAfter)
				require.EqualValues(t, 7, heightAfter.Uint64())
			}
		})
	}
}

// A child stops after it has stored a block and before it marks it as finalizing. After the restart it
// builds the same root under a new proposal ID and gets a parent proof for it. It must finalize the
// stored block.
func TestRestartedChildFinalizesItsStoredBlock(t *testing.T) {
	rm, _, _ := newSameRoundTestManager(t, "test_child_stored_block")
	rm.config.Sharding.Mode = config.ShardingModeChild
	ctx := t.Context()
	const ref = uint64(1755000001)
	number := api.NewBigIntFromUint64(1)
	root, _, err := rm.CommittedRoot(ctx)
	require.NoError(t, err)
	var proofs byte
	propose := func(proposalID string, blockRoot []byte) (*models.Block, error) {
		snapshot, err := rm.smtBackend.CreateSnapshot(ctx)
		require.NoError(t, err)
		rm.currentRound = &Round{Number: number, ReferenceTime: ref, ProposalID: proposalID, Snapshot: snapshot}
		// Every restart gets a new parent proof.
		proofs++
		block := models.NewBlock(number, "unicity", 0, "1.0", "test", blockRoot, nil, []byte{proofs}, ref)
		block.ParentFragment = &api.ParentInclusionFragment{CertificateBytes: append(make([]byte, api.BitmapSize), bytes.Repeat([]byte{proofs}, api.SiblingSize)...), ShardLeafValue: blockRoot}
		block.ParentBlockNumber = uint64(proofs)
		block.ProposalID = proposalID
		return block, rm.ensureDurableProposal(ctx, rm.currentRound, block)
	}
	_, err = propose("before the restart", root)
	require.NoError(t, err)
	_, err = propose("another root", bytes.Repeat([]byte{7}, api.SiblingSize))
	require.ErrorContains(t, err, "root mismatch")

	block, err := propose("after the restart", root)
	require.NoError(t, err)
	require.NoError(t, rm.FinalizeBlock(ctx, block))
	stored, err := rm.storage.BlockStorage().GetByNumber(ctx, number)
	require.NoError(t, err)
	require.NotNil(t, stored)
	require.Equal(t, "before the restart", stored.ProposalID)
	require.Equal(t, block.UnicityCertificate, stored.UnicityCertificate, "the certificate and the fragment are of one proof")
	require.Equal(t, block.ParentFragment, stored.ParentFragment)
	require.Equal(t, block.ParentBlockNumber, stored.ParentBlockNumber)

	duplicate, err := propose("after it was finalized", root)
	require.NoError(t, err)
	require.NoError(t, rm.FinalizeBlock(ctx, duplicate))
	again, err := rm.storage.BlockStorage().GetByNumber(ctx, number)
	require.NoError(t, err)
	require.Equal(t, stored, again, "a finalized block is kept")
}
