package round

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/unicitynetwork/aggregator-go/internal/bft"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/smt"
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
