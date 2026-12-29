package round

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/unicitynetwork/bft-go-base/types"

	"github.com/unicitynetwork/aggregator-go/internal/bft"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/smt"
	"github.com/unicitynetwork/aggregator-go/internal/storage/interfaces"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// lockingParentClient stands in for the BFT client. Like the real one, it holds a lock while its
// certificate handler starts a round, and a certification request waits for that lock.
type lockingParentClient struct {
	mu        sync.Mutex
	refuse    map[uint64]error
	proposals []*models.Block
	attempts  []uint64
	lastCtx   context.Context // of the last accepted request
	waiting   atomic.Int32    // requests that have reached the lock
}

func (c *lockingParentClient) Start(context.Context) error              { return nil }
func (c *lockingParentClient) Stop()                                    {}
func (c *lockingParentClient) WaitForInitialized(context.Context) error { return nil }

func (c *lockingParentClient) CertificationRequest(ctx context.Context, block *models.Block) error {
	c.waiting.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	c.attempts = append(c.attempts, block.Index.Uint64())
	if err := c.refuse[block.Index.Uint64()]; err != nil {
		return err
	}
	c.proposals = append(c.proposals, block)
	c.lastCtx = ctx
	return nil
}

func (c *lockingParentClient) startRound(ctx context.Context, prm *ParentRoundManager, number, referenceTime uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return prm.StartNewRound(ctx, api.NewBigIntFromUint64(number), referenceTime)
}

func (c *lockingParentClient) proposed() []*models.Block {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]*models.Block(nil), c.proposals...)
}

func (c *lockingParentClient) attempted(number uint64) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	count := 0
	for _, attempt := range c.attempts {
		if attempt == number {
			count++
		}
	}
	return count
}

func (suite *ParentRoundManagerTestSuite) newActiveParent(collect time.Duration) (*ParentRoundManager, *lockingParentClient) {
	cfg := *suite.cfg
	cfg.Sharding.ParentCollectPhaseDuration = collect
	prm, err := NewParentRoundManager(suite.T().Context(), &cfg, suite.logger, suite.storage, nil, suite.eventBus,
		smt.NewThreadSafeSMT(smt.NewParentSparseMerkleTree(api.SHA256, cfg.Sharding.ShardIDLength)), suite.storage.TrustBaseStorage())
	suite.Require().NoError(err)
	client := &lockingParentClient{refuse: map[uint64]error{}}
	prm.bftClient = client
	prm.activeCtx, prm.activeCancel = context.WithCancel(context.Background())
	return prm, client
}

// StartNewRound is called with the lock of the certificate handler held, and the proposal waits for
// that lock. It must return without waiting for the proposal.
func (suite *ParentRoundManagerTestSuite) TestStartNewRoundDoesNotWaitForItsProposal() {
	prm, client := suite.newActiveParent(10 * time.Millisecond)
	defer prm.Stop(context.Background())

	returned := make(chan error, 1)
	go func() { returned <- client.startRound(context.Background(), prm, 1, 100) }()
	select {
	case err := <-returned:
		suite.Require().NoError(err)
	case <-time.After(5 * time.Second):
		suite.FailNow("StartNewRound waits for the certification request")
	}
	suite.Require().Eventually(func() bool { return len(client.proposed()) == 1 }, 5*time.Second, 5*time.Millisecond)
	suite.Require().EqualValues(100, client.proposed()[0].ReferenceTime)

	// The BFT client sends the request in the background, with the context it was given.
	prm.roundWG.Wait()
	requestCtx := client.lastCtx
	suite.Require().NoError(requestCtx.Err(), "the request is cancelled when its round has been processed")
	suite.Require().NoError(client.startRound(context.Background(), prm, 2, 200))
	suite.Require().Error(requestCtx.Err(), "a replaced round is cancelled")
}

// A round that timed out after its proposal was sent is not finalized. The next round takes over its
// shard updates, except where the shard has submitted a newer one, and does not take over those of a
// finalized round.
func (suite *ParentRoundManagerTestSuite) TestNextRoundTakesOverUpdatesOfUnfinalizedRound() {
	ctx := context.Background()
	prm, client := suite.newActiveParent(50 * time.Millisecond)
	defer prm.Stop(ctx)
	rootOf := func(updates map[int][]byte) []byte {
		tree := smt.NewThreadSafeSMT(smt.NewParentSparseMerkleTree(api.SHA256, suite.cfg.Sharding.ShardIDLength))
		var leaves []*smt.Leaf
		for shardID, root := range updates {
			leaves = append(leaves, smt.NewLeaf(models.NewShardRootUpdate(shardID, root).GetPath(), root))
		}
		_, err := tree.AddLeaves(leaves)
		suite.Require().NoError(err)
		return tree.GetRootHashRaw()
	}
	waitProposals := func(count int) *models.Block {
		suite.Require().Eventually(func() bool { return len(client.proposed()) == count }, 5*time.Second, 5*time.Millisecond)
		return client.proposed()[count-1]
	}

	suite.Require().NoError(client.startRound(ctx, prm, 1, 100))
	suite.Require().NoError(prm.SubmitShardRoot(ctx, models.NewShardRootUpdate(16, makeTestHash(0xA1))))
	suite.Require().NoError(prm.SubmitShardRoot(ctx, models.NewShardRootUpdate(17, makeTestHash(0xB1))))
	first := waitProposals(1)
	suite.Require().Equal(rootOf(map[int][]byte{16: makeTestHash(0xA1), 17: makeTestHash(0xB1)}), []byte(first.RootHash))

	// Round 1 times out. Shard 17 submits a newer root before round 2 starts.
	suite.Require().NoError(prm.SubmitShardRoot(ctx, models.NewShardRootUpdate(17, makeTestHash(0xB2))))
	suite.Require().NoError(client.startRound(ctx, prm, 2, 200))
	second := waitProposals(2)
	suite.Require().EqualValues(2, second.Index.Uint64())
	suite.Require().EqualValues(200, second.ReferenceTime)
	suite.Require().Equal(rootOf(map[int][]byte{16: makeTestHash(0xA1), 17: makeTestHash(0xB2)}), []byte(second.RootHash))

	second.UnicityCertificate = []byte{1}
	suite.Require().NoError(prm.FinalizeBlock(ctx, second))
	suite.Require().NoError(client.startRound(ctx, prm, 3, 300))
	third := waitProposals(3)
	suite.Require().Equal([]byte(second.RootHash), []byte(third.RootHash))
	prm.roundMutex.RLock()
	defer prm.roundMutex.RUnlock()
	suite.Require().Empty(prm.currentRound.ProcessedShardUpdates, "the updates of a finalized round are committed")
}

// A round replaced while it collects updates or retries its proposal stops, and does not process
// the round that replaced it.
func (suite *ParentRoundManagerTestSuite) TestReplacedRoundStops() {
	ctx := context.Background()
	prm, client := suite.newActiveParent(100 * time.Millisecond)
	defer prm.Stop(ctx)

	suite.Require().NoError(client.startRound(ctx, prm, 1, 100))
	client.refuse[3] = bft.ErrStaleCertificationRound
	suite.Require().NoError(client.startRound(ctx, prm, 3, 300)) // round 1 is still collecting
	suite.Require().Eventually(func() bool { return client.attempted(3) == 1 }, 5*time.Second, 5*time.Millisecond)
	suite.Require().NoError(client.startRound(ctx, prm, 5, 500)) // round 3 is waiting to retry
	suite.Require().NoError(client.startRound(ctx, prm, 4, 400)) // an older round changes nothing
	suite.Require().NoError(client.startRound(ctx, prm, 5, 500)) // nor does the same one

	done := make(chan struct{})
	go func() { prm.roundWG.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		suite.FailNow("a replaced round keeps running")
	}
	suite.Require().Equal([]uint64{3, 5}, client.attempts)

	// The same round with a newer reference time replaces the old one, which would be refused as stale.
	suite.Require().NoError(client.startRound(ctx, prm, 5, 600))
	suite.Require().Eventually(func() bool { return len(client.proposed()) == 2 }, 5*time.Second, 5*time.Millisecond)
	suite.Require().EqualValues(600, client.proposed()[1].ReferenceTime)
}

// A round is replaced by the certificate handler while its request waits for the handler's lock. The
// request must not go through afterwards: it would take the place of the proposal of its successor.
func (suite *ParentRoundManagerTestSuite) TestReplacedRoundDoesNotSubmitItsWaitingProposal() {
	ctx := context.Background()
	prm, client := suite.newActiveParent(time.Millisecond)
	defer prm.Stop(ctx)

	func() {
		client.mu.Lock()
		defer client.mu.Unlock() // also when an assertion fails, or prm.Stop would wait for the request
		suite.Require().NoError(prm.StartNewRound(ctx, api.NewBigIntFromUint64(1), 100))
		suite.Require().Eventually(func() bool { return client.waiting.Load() == 1 }, 5*time.Second, time.Millisecond)
		suite.Require().NoError(prm.StartNewRound(ctx, api.NewBigIntFromUint64(1), 200))
	}()

	prm.roundWG.Wait()
	suite.Require().Len(client.proposals, 1)
	suite.Require().EqualValues(200, client.proposals[0].ReferenceTime)
}

// A certificate for a round that is over starts no round, but its reference time is recorded for later
// ones. The running round keeps the reference time it was started with.
func (suite *ParentRoundManagerTestSuite) TestProposalKeepsTheReferenceTimeOfItsRound() {
	ctx := context.Background()
	prm, client := suite.newActiveParent(100 * time.Millisecond)
	defer prm.Stop(ctx)
	suite.Require().NoError(client.startRound(ctx, prm, 5, 100))
	suite.Require().NoError(client.startRound(ctx, prm, 4, 300))
	suite.Require().EqualValues(300, prm.lastReferenceTime())
	suite.Require().Eventually(func() bool { return len(client.proposed()) == 1 }, 5*time.Second, 5*time.Millisecond)
	suite.Require().EqualValues(5, client.proposed()[0].Index.Uint64())
	suite.Require().EqualValues(100, client.proposed()[0].ReferenceTime)
}

// Certificates that repeat faster than the collect phase must not put off the proposal forever.
func (suite *ParentRoundManagerTestSuite) TestRepeatedStartsKeepTheCollectDeadline() {
	ctx := context.Background()
	prm, client := suite.newActiveParent(200 * time.Millisecond)
	defer prm.Stop(ctx)
	for i := uint64(1); i <= 20 && len(client.proposed()) == 0; i++ {
		suite.Require().NoError(client.startRound(ctx, prm, i, 100*i))
		time.Sleep(50 * time.Millisecond)
	}
	suite.Require().NotEmpty(client.proposed(), "no round was proposed")
}

// Deactivation ends a round that is still running, and no round starts after it.
func (suite *ParentRoundManagerTestSuite) TestDeactivateStopsTheRunningRound() {
	ctx := context.Background()
	prm, client := suite.newActiveParent(time.Hour)
	suite.Require().NoError(client.startRound(ctx, prm, 1, 100))
	done := make(chan error, 1)
	go func() { done <- prm.Deactivate(ctx) }()
	select {
	case err := <-done:
		suite.Require().NoError(err)
	case <-time.After(5 * time.Second):
		suite.FailNow("Deactivate waits for the running round")
	}
	suite.Require().ErrorIs(client.startRound(ctx, prm, 2, 200), ErrDeactivated)
	suite.Require().Empty(client.proposed())
}

// The proposal is stored with its shard updates before the request can reach the root chain, and the
// certified block takes its place.
func (suite *ParentRoundManagerTestSuite) TestProposalIsStoredBeforeItsRequest() {
	ctx := context.Background()
	prm, client := suite.newActiveParent(50 * time.Millisecond)
	defer prm.Stop(ctx)
	base := prm.parentSMT.GetRootHashRaw()

	client.mu.Lock() // holds the request back
	unlock := sync.OnceFunc(client.mu.Unlock)
	defer unlock()
	suite.Require().NoError(prm.StartNewRound(ctx, api.NewBigIntFromUint64(1), 100))
	suite.Require().NoError(prm.SubmitShardRoot(ctx, models.NewShardRootUpdate(17, makeTestHash(0xB1))))
	suite.Require().NoError(prm.SubmitShardRoot(ctx, models.NewShardRootUpdate(16, makeTestHash(0xA1))))
	suite.Require().Eventually(func() bool { return client.waiting.Load() == 1 }, 5*time.Second, time.Millisecond)

	stored, found, err := prm.LoadDurableProposal(ctx, api.NewBigIntFromUint64(1))
	suite.Require().NoError(err)
	suite.Require().True(found, "the request is sent before its proposal is stored")
	suite.Require().Equal([]models.ShardRoot{{ShardID: 16, RootHash: makeTestHash(0xA1)}, {ShardID: 17, RootHash: makeTestHash(0xB1)}}, stored.ShardRoots)
	suite.Require().Equal(base, []byte(stored.ProposalBaseRoot))
	suite.Require().EqualValues(100, stored.ReferenceTime)
	latest, err := suite.storage.BlockStorage().GetLatest(ctx)
	suite.Require().NoError(err)
	suite.Require().Nil(latest, "a proposal is not a finalized block")

	unlock()
	suite.Require().Eventually(func() bool { return len(client.proposed()) == 1 }, 5*time.Second, 5*time.Millisecond)
	block := client.proposed()[0]
	suite.Require().Equal([]byte(stored.RootHash), []byte(block.RootHash))
	block.UnicityCertificate = []byte{1}
	suite.Require().NoError(prm.FinalizeBlock(ctx, block))

	_, found, err = prm.LoadDurableProposal(ctx, api.NewBigIntFromUint64(1))
	suite.Require().NoError(err)
	suite.Require().False(found)
	latest, err = suite.storage.BlockStorage().GetLatest(ctx)
	suite.Require().NoError(err)
	suite.Require().Equal([]byte(block.RootHash), []byte(latest.RootHash))
	suite.Require().Empty(latest.ShardRoots)
}

// A parent whose state is not the certified one cannot certify shard roots, so it does not take them.
func (suite *ParentRoundManagerTestSuite) TestParentIsNotReadyBehindTheCertifiedState() {
	ctx := context.Background()
	prm, client := suite.newActiveParent(time.Millisecond)
	defer prm.Stop(ctx)
	prm.ready.Store(true)

	client.refuse[1] = bft.ErrStaleCertificationRound
	client.refuse[2] = fmt.Errorf("refused: %w", bft.ErrCertifiedStateMismatch)
	suite.Require().NoError(client.startRound(ctx, prm, 1, 100))
	suite.Require().Eventually(func() bool { return client.attempted(1) > 0 }, 5*time.Second, time.Millisecond)
	suite.Require().Never(func() bool { return !prm.IsReady() }, 100*time.Millisecond, 5*time.Millisecond, "a stale request says nothing about the state")
	suite.Require().NoError(client.startRound(ctx, prm, 2, 200))
	suite.Require().Eventually(func() bool { return !prm.IsReady() }, 5*time.Second, time.Millisecond)
	suite.Require().NoError(client.startRound(ctx, prm, 3, 300))
	suite.Require().Eventually(prm.IsReady, 5*time.Second, time.Millisecond)
}

// The stub does not certify a proposal that a stopped parent left behind. The next start replaces it,
// also when its reference time is ahead of the clock.
func (suite *ParentRoundManagerTestSuite) TestActivationWithoutBFTReplacesALeftoverProposal() {
	ctx := context.Background()
	left := models.NewBlock(api.NewBigIntFromUint64(1), "unicity", 0, "1.0", "test", makeTestHash(1), nil, nil, uint64(time.Now().Add(time.Hour).Unix()))
	left.Status = models.FinalityStatusProposed
	suite.Require().NoError(suite.storage.BlockStorage().(parentBlockStorage).StoreParentProposal(ctx, left))

	prm, err := NewParentRoundManager(ctx, suite.cfg, suite.logger, suite.storage, nil, suite.eventBus,
		smt.NewThreadSafeSMT(smt.NewParentSparseMerkleTree(api.SHA256, suite.cfg.Sharding.ShardIDLength)), suite.storage.TrustBaseStorage())
	suite.Require().NoError(err)
	defer prm.Stop(ctx)
	suite.Require().NoError(prm.Start(ctx))
	suite.Require().NoError(prm.Activate(ctx))
	suite.Require().Eventually(func() bool {
		block, err := suite.storage.BlockStorage().GetByNumber(ctx, api.NewBigIntFromUint64(1))
		return err == nil && block != nil
	}, 10*time.Second, 20*time.Millisecond)
}

// Abandoning a proposal must not touch another one that has taken its place, for example the one of a
// new leader.
func (suite *ParentRoundManagerTestSuite) TestAbandonLeavesAReplacementAlone() {
	ctx := context.Background()
	prm, _ := suite.newActiveParent(time.Hour)
	defer prm.Stop(ctx)
	number := api.NewBigIntFromUint64(1)
	store := func(root byte, referenceTime uint64) *models.Block {
		block := models.NewBlock(number, "unicity", 0, "1.0", "test", makeTestHash(root), nil, nil, referenceTime)
		suite.Require().NoError(prm.storeProposal(ctx, block, nil))
		return block
	}
	old := store(1, 100)
	replacement := store(2, 200)

	suite.Require().NoError(prm.AbandonDurableProposal(ctx, old))
	stored, found, err := prm.LoadDurableProposal(ctx, number)
	suite.Require().NoError(err)
	suite.Require().True(found)
	suite.Require().Equal([]byte(replacement.RootHash), []byte(stored.RootHash))

	suite.Require().NoError(prm.AbandonDurableProposal(ctx, replacement))
	_, found, err = prm.LoadDurableProposal(ctx, number)
	suite.Require().NoError(err)
	suite.Require().False(found)
}

// After a restart the parent has no round until its stored proposal, which it has sent again, is
// certified. The shard roots submitted until then belong to the next round.
func (suite *ParentRoundManagerTestSuite) TestUpdatesBeforeTheFirstRoundAreKept() {
	ctx := context.Background()
	prm, client := suite.newActiveParent(time.Millisecond)
	defer prm.Stop(ctx)
	update := models.NewShardRootUpdate(16, makeTestHash(0xA1))
	suite.Require().NoError(prm.SubmitShardRoot(ctx, update))
	suite.Require().NoError(client.startRound(ctx, prm, 2, 100))
	suite.Require().Eventually(func() bool { return len(client.proposed()) == 1 }, 5*time.Second, time.Millisecond)
	suite.Require().Equal([]models.ShardRoot{{ShardID: 16, RootHash: update.RootHash}}, client.proposed()[0].ShardRoots)

	suite.Require().NoError(prm.Deactivate(ctx))
	suite.Require().Error(prm.SubmitShardRoot(ctx, update), "an inactive parent takes no shard roots")
}

// The transaction that finalizes a round can succeed without its reply arriving. The round is then tried
// again from its proposal, and has to complete with the stored block.
func (suite *ParentRoundManagerTestSuite) TestRoundFinalizedInStorageCanBeTriedAgain() {
	ctx := context.Background()
	prm, _ := suite.newActiveParent(time.Hour)
	defer prm.Stop(ctx)
	newBlock := func(root byte, certificate []byte) *models.Block {
		return models.NewBlock(api.NewBigIntFromUint64(1), "unicity", 0, "1.0", "test", makeTestHash(root), nil, certificate, 100)
	}
	suite.Require().NoError(suite.storage.BlockStorage().(interface{ CreateIndexes(context.Context) error }).CreateIndexes(ctx))
	suite.Require().NoError(prm.storeProposal(ctx, newBlock(1, nil), nil))
	suite.Require().NoError(prm.storeFinalizedBlock(ctx, newBlock(1, []byte{1}), nil))

	suite.Require().NoError(prm.storeProposal(ctx, newBlock(1, nil), nil))
	suite.Require().NoError(prm.storeFinalizedBlock(ctx, newBlock(1, []byte{2}), nil))
	suite.Require().ErrorIs(prm.storeProposal(ctx, newBlock(2, nil), nil), interfaces.ErrDuplicateKey)
	stored, err := suite.storage.BlockStorage().GetByNumber(ctx, api.NewBigIntFromUint64(1))
	suite.Require().NoError(err)
	suite.Require().Equal([]byte{1}, []byte(stored.UnicityCertificate))
}

// Deactivation removes the round while the certificate handler may be finalizing it. The shard updates
// then come from the stored proposal, or the block would be stored without them.
func (suite *ParentRoundManagerTestSuite) TestFinalizeWithoutItsRoundUsesTheStoredProposal() {
	ctx := context.Background()
	prm, client := suite.newActiveParent(20 * time.Millisecond)
	defer prm.Stop(ctx)
	suite.Require().NoError(client.startRound(ctx, prm, 1, 100))
	suite.Require().NoError(prm.SubmitShardRoot(ctx, models.NewShardRootUpdate(16, makeTestHash(0xA1))))
	suite.Require().Eventually(func() bool { return len(client.proposed()) == 1 }, 5*time.Second, time.Millisecond)
	block := client.proposed()[0]
	uc, err := types.Cbor.Marshal(types.UnicityCertificate{InputRecord: &types.InputRecord{RoundNumber: 1, Hash: []byte(block.RootHash), Timestamp: 100}})
	suite.Require().NoError(err)
	block.UnicityCertificate = uc
	suite.Require().NoError(prm.Deactivate(ctx))

	suite.Require().NoError(prm.FinalizeBlock(ctx, block))
	suite.Require().Equal([]byte(block.RootHash), prm.parentSMT.GetRootHashRaw())
	nodes, err := suite.storage.SmtStorage().GetAll(ctx)
	suite.Require().NoError(err)
	suite.Require().Len(nodes, 1)
	suite.Require().Equal(makeTestHash(0xA1), []byte(nodes[0].Value))
}

// Run with -race: a certificate commits one snapshot while a round adds its leaves to another.
func (suite *ParentRoundManagerTestSuite) TestSnapshotsAreCommittedWhileLeavesAreAdded() {
	prm, _ := suite.newActiveParent(time.Hour)
	defer prm.Stop(context.Background())
	run := func(shardID int, commit bool) {
		for i := range 200 {
			snapshot := prm.parentSMT.CreateSnapshot()
			update := models.NewShardRootUpdate(shardID, makeTestHash(byte(i+1)))
			suite.NoError(prm.addShardLeaves(snapshot, map[int]*models.ShardRootUpdate{shardID: update}))
			if commit {
				prm.commitSnapshot(snapshot)
			}
		}
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); run(17, false) }()
	run(16, true)
	wg.Wait()
}
