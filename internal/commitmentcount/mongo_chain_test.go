package commitmentcount_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	tcmongodb "github.com/testcontainers/testcontainers-go/modules/mongodb"
	"github.com/unicitynetwork/bft-go-base/types"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/unicitynetwork/aggregator-go/internal/commitmentcount"
	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/storage/mongodb"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// These tests walk chains written by the real Mongo block and record
// storages: the counter must equal what get_block_records reports summed over
// every finalized block.

const mongoTimeout = 30 * time.Second

// setupTestClient starts a MongoDB container and returns a client to it.
func setupTestClient(t *testing.T) *mongo.Client {
	t.Helper()
	ctx := t.Context()

	container, err := tcmongodb.Run(ctx, "mongo:7.0")
	if err != nil {
		t.Skipf("Skipping MongoDB tests - cannot start MongoDB container: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), mongoTimeout)
		defer cancel()
		if err := container.Terminate(ctx); err != nil {
			t.Logf("Failed to terminate MongoDB container: %v", err)
		}
	})

	uri, err := container.ConnectionString(ctx)
	require.NoError(t, err)
	connectCtx, cancel := context.WithTimeout(ctx, mongoTimeout)
	defer cancel()
	client, err := mongo.Connect(connectCtx, options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), mongoTimeout)
		defer cancel()
		if err := client.Disconnect(ctx); err != nil {
			t.Logf("Failed to disconnect MongoDB client: %v", err)
		}
	})
	require.NoError(t, client.Ping(connectCtx, nil))
	return client
}

func bi(n int64) *api.BigInt { return api.NewBigInt(big.NewInt(n)) }

// certHash is block n's certificate InputRecord.Hash.
func certHash(n int64) []byte {
	h := sha256.Sum256([]byte(fmt.Sprintf("block-%d", n)))
	return h[:]
}

// genesisHash is the certificate hash observed on live genesis blocks.
var genesisHash = make([]byte, 32)

func ucBytes(t *testing.T, prev, hash []byte) api.HexBytes {
	t.Helper()
	raw, err := types.Cbor.Marshal(&types.UnicityCertificate{
		Version: 1,
		InputRecord: &types.InputRecord{
			Version:      1,
			RoundNumber:  1,
			PreviousHash: prev,
			Hash:         hash,
		},
	})
	require.NoError(t, err)
	return raw
}

func proposalOf(n int64) string { return fmt.Sprintf("p%d", n) }

func stateIDHex(seq int) string {
	s := fmt.Sprintf("%x", seq)
	return strings.Repeat("0", api.StateTreeKeyLengthBytes*2-len(s)) + s
}

func certData() models.CertificationData {
	return models.CertificationData{
		OwnerPredicate:  api.NewPayToPublicKeyPredicate([]byte("test_public_key_1234567890abcdef")),
		SourceStateHash: api.RequireNewImprintV2("0xabcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890"),
		TransactionHash: api.RequireNewImprintV2("0x1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef"),
		Witness:         api.HexBytes("test_signature_1234567890abcdef"),
	}
}

// chain writes blocks and records into one database through the real storages.
type chain struct {
	t       *testing.T
	ctx     context.Context
	db      *mongo.Database
	blocks  *mongodb.BlockStorage
	records *mongodb.AggregatorRecordStorage
	counts  *mongodb.CommitmentCountStorage
	seq     int
}

func newChain(t *testing.T, client *mongo.Client, dbName string) *chain {
	t.Helper()
	db := client.Database(dbName)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), mongoTimeout)
		defer cancel()
		if err := db.Drop(ctx); err != nil {
			t.Logf("Failed to drop test database: %v", err)
		}
	})
	c := &chain{
		t:       t,
		ctx:     context.Background(),
		db:      db,
		blocks:  mongodb.NewBlockStorage(db),
		records: mongodb.NewAggregatorRecordStorage(db),
		counts:  mongodb.NewCommitmentCountStorage(db),
	}
	require.NoError(t, c.blocks.CreateIndexes(c.ctx))
	require.NoError(t, c.records.CreateIndexes(c.ctx))
	return c
}

func (c *chain) newBlock(n int64, proposalID string, uc api.HexBytes) *models.Block {
	b := models.NewBlock(bi(n), "test-chain", 0, "1", "test", api.HexBytes(make([]byte, 32)), nil, uc, 1755000000)
	b.ProposalID = proposalID
	b.Status = models.FinalityStatusProposed
	return b
}

// newRecords builds k records of block n under proposalID.
func (c *chain) newRecords(n int64, proposalID string, k int) []*models.AggregatorRecord {
	rs := make([]*models.AggregatorRecord, k)
	for i := range rs {
		c.seq++
		req := models.NewCertificationRequest(api.RequireNewImprintV2(stateIDHex(c.seq)), certData())
		r := models.NewAggregatorRecord(req, bi(n), bi(int64(i)))
		r.ProposalID = proposalID
		rs[i] = r
	}
	return rs
}

// addRecords stores k records of block n under proposalID.
func (c *chain) addRecords(n int64, proposalID string, k int) {
	c.t.Helper()
	if k == 0 {
		return
	}
	require.NoError(c.t, c.records.StoreBatch(c.ctx, c.newRecords(n, proposalID, k)))
}

// propose stores block n as the round manager does before certification: an
// unfinalized proposed block without a certificate, with k records under
// proposalID.
func (c *chain) propose(n int64, proposalID string, k int) {
	c.t.Helper()
	require.NoError(c.t, c.blocks.Store(c.ctx, c.newBlock(n, proposalID, nil)))
	c.addRecords(n, proposalID, k)
}

// finalize certifies proposed block n with a certificate linking prev to
// hash, the way the round manager does once the certificate arrives.
func (c *chain) finalize(n int64, prev, hash []byte) {
	c.t.Helper()
	b, err := c.blocks.GetByNumberAnyFinalization(c.ctx, bi(n))
	require.NoError(c.t, err)
	require.NotNil(c.t, b, "block %d", n)
	b.UnicityCertificate = ucBytes(c.t, prev, hash)
	require.NoError(c.t, c.blocks.SetFinalizedWithCertificate(c.ctx, b))
}

// block proposes and finalizes block n under proposal p<n> with k records.
func (c *chain) block(n int64, prev, hash []byte, k int) {
	c.t.Helper()
	c.propose(n, proposalOf(n), k)
	c.finalize(n, prev, hash)
}

// blockStoredCertified stores block n with its certificate already set, then
// marks it finalized: the storage's other finalize path.
func (c *chain) blockStoredCertified(n int64, prev, hash []byte, k int) {
	c.t.Helper()
	require.NoError(c.t, c.blocks.Store(c.ctx, c.newBlock(n, proposalOf(n), ucBytes(c.t, prev, hash))))
	c.addRecords(n, proposalOf(n), k)
	require.NoError(c.t, c.blocks.SetFinalized(c.ctx, bi(n), true))
}

// recordsOfFinalizedBlocks sums get_block_records over every block up to through.
func (c *chain) recordsOfFinalizedBlocks(through int64) uint64 {
	c.t.Helper()
	var sum uint64
	for n := int64(0); n <= through; n++ {
		rs, err := c.records.GetByBlockNumber(c.ctx, bi(n))
		require.NoError(c.t, err)
		sum += uint64(len(rs))
	}
	return sum
}

func (c *chain) latest() int64 {
	c.t.Helper()
	l, err := c.blocks.GetLatestNumber(c.ctx)
	require.NoError(c.t, err)
	require.NotNil(c.t, l)
	return l.Int64()
}

func (c *chain) counter() *commitmentcount.Counter {
	c.t.Helper()
	ctr, err := c.counts.Get(c.ctx)
	require.NoError(c.t, err)
	require.NotNil(c.t, ctr, "no counter written")
	return ctr
}

func (c *chain) indexer(pageSize int) *commitmentcount.Indexer {
	c.t.Helper()
	return c.indexerOver(c.counts, pageSize)
}

func (c *chain) indexerOver(store commitmentcount.Store, pageSize int) *commitmentcount.Indexer {
	c.t.Helper()
	log, err := logger.New("error", "text", "stdout", false)
	require.NoError(c.t, err)
	return commitmentcount.NewIndexer(store, c.blocks.GetLatestNumber, commitmentcount.Options{PageSize: pageSize}, log)
}

// run steps ix until a step counts nothing and returns how many steps it took.
func (c *chain) run(ix *commitmentcount.Indexer) int {
	c.t.Helper()
	for steps := 1; steps <= 100_000; steps++ {
		n, err := ix.Step(c.ctx)
		require.NoError(c.t, err)
		if n == 0 {
			return steps
		}
	}
	c.t.Fatal("the indexer never caught up")
	return 0
}

// requireCountedThrough checks the counter covers exactly the finalized
// blocks up to through, which must be the latest finalized block.
func (c *chain) requireCountedThrough(through int64, hash []byte) {
	c.t.Helper()
	ctr := c.counter()
	require.Equal(c.t, through, ctr.CountedThroughBlock.Int64(), "countedThroughBlock")
	require.Equal(c.t, c.latest(), ctr.CountedThroughBlock.Int64(), "countedThroughBlock is the latest finalized block")
	require.Equal(c.t, c.recordsOfFinalizedBlocks(through), ctr.Count, "count equals get_block_records summed over finalized blocks")
	require.Equal(c.t, hash, ctr.RootHash, "rootHash is the counted block's certificate hash")
}

// buildMainChain writes blocks 7..16 with a leading gap, empty blocks, an
// abandoned block 12 whose records stay under its number, a stray proposal
// under finalized block 8, and a number (15) that was never stored. It returns
// the count get_block_records gives for it, worked out by hand.
func (c *chain) buildMainChain() uint64 {
	c.t.Helper()
	c.block(7, nil, genesisHash, 2) // genesis: no previous hash
	c.block(8, genesisHash, certHash(8), 3)
	c.addRecords(8, "p8-old", 2) // an earlier proposal for 8 that never finalized
	c.block(9, certHash(8), certHash(9), 0)
	c.blockStoredCertified(10, certHash(9), certHash(10), 1)
	c.block(11, certHash(10), certHash(11), 4)

	// Round 12 timed out: its block was stored with records but abandoned.
	c.propose(12, "p12-old", 3)
	require.NoError(c.t, c.blocks.SetStatus(c.ctx, bi(12), models.FinalityStatusAbandoned))
	// 13 follows 11 in the certified chain.
	c.block(13, certHash(11), certHash(13), 2)
	c.block(14, certHash(13), certHash(14), 0)
	// 15 was never stored.
	c.block(16, certHash(14), certHash(16), 5)
	return 2 + 3 + 0 + 1 + 4 + 2 + 0 + 5
}

// extend appends finalized blocks from..to after the main chain, each
// linked to the one before, with n%3 records each. 16 must be the last block.
func (c *chain) extend(from, to int64) {
	c.t.Helper()
	prev := certHash(16)
	for n := from; n <= to; n++ {
		c.block(n, prev, certHash(n), int(n%3))
		prev = certHash(n)
	}
}

func TestMongoChain_CountEqualsBlockRecords(t *testing.T) {
	client := setupTestClient(t)
	c := newChain(t, client, "chain")
	want := c.buildMainChain()
	require.Equal(t, want, c.recordsOfFinalizedBlocks(16), "get_block_records skips the abandoned and stray proposals")

	ix := c.indexer(10_000)
	c.run(ix)
	c.requireCountedThrough(16, certHash(16))
	require.Equal(t, want, c.counter().Count)
	require.Nil(t, ix.Status().StalledBefore)

	// 17 is proposed but not finalized: nothing past 16 is counted.
	c.propose(17, proposalOf(17), 3)
	c.run(ix)
	c.requireCountedThrough(16, certHash(16))

	// Blocks finalized after the counter passed the earlier ones.
	c.finalize(17, certHash(16), certHash(17))
	c.block(18, certHash(17), certHash(18), 0)
	c.block(19, certHash(18), certHash(19), 2)
	c.run(ix)
	c.requireCountedThrough(19, certHash(19))
	require.Equal(t, want+3+0+2, c.counter().Count)
}

func TestMongoChain_RestartMidBackfill(t *testing.T) {
	client := setupTestClient(t)
	restarted := newChain(t, client, "restarted")
	want := restarted.buildMainChain()
	single := newChain(t, client, "single")
	require.Equal(t, want, single.buildMainChain())

	n, err := restarted.indexer(3).Step(context.Background())
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.Equal(t, int64(9), restarted.counter().CountedThroughBlock.Int64(), "one page of three blocks")

	restarted.run(restarted.indexer(3)) // a new indexer, as after a restart
	restarted.requireCountedThrough(16, certHash(16))

	single.run(single.indexer(3))
	require.Equal(t, single.counter(), restarted.counter(), "the same counter as one uninterrupted run")
	require.Equal(t, want, restarted.counter().Count)
}

// casCounter counts the compare-and-sets an indexer loses. It pauses before
// each advance so two indexers reading the same counter overlap.
type casCounter struct {
	*mongodb.CommitmentCountStorage
	lost atomic.Int64
}

func (s *casCounter) Advance(ctx context.Context, from *api.BigInt, to commitmentcount.Counter) (bool, error) {
	time.Sleep(2 * time.Millisecond)
	ok, err := s.CommitmentCountStorage.Advance(ctx, from, to)
	if err == nil && !ok {
		s.lost.Add(1)
	}
	return ok, err
}

func (s *casCounter) Create(ctx context.Context, to commitmentcount.Counter) (bool, error) {
	ok, err := s.CommitmentCountStorage.Create(ctx, to)
	if err == nil && !ok {
		s.lost.Add(1)
	}
	return ok, err
}

func TestMongoChain_TwoIndexersConcurrent(t *testing.T) {
	client := setupTestClient(t)
	shared := newChain(t, client, "shared")
	shared.buildMainChain()
	shared.extend(17, 216)
	single := newChain(t, client, "single")
	single.buildMainChain()
	single.extend(17, 216)
	latest := shared.latest()

	ctx := context.Background()
	stores := []*casCounter{{CommitmentCountStorage: shared.counts}, {CommitmentCountStorage: shared.counts}}
	errs := make(chan error, len(stores))
	var wg sync.WaitGroup
	for _, store := range stores {
		ix := shared.indexerOver(store, 3)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for steps := 0; steps < 100_000; steps++ {
				n, err := ix.Step(ctx)
				if err != nil {
					errs <- err
					return
				}
				if n > 0 {
					continue
				}
				// 0 is either caught up or a lost compare-and-set.
				ctr, err := shared.counts.Get(ctx)
				if err != nil {
					errs <- err
					return
				}
				if ctr != nil && ctr.CountedThroughBlock.Int64() == latest {
					return
				}
			}
			errs <- errors.New("an indexer never caught up")
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	lost := stores[0].lost.Load() + stores[1].lost.Load()
	t.Logf("compare-and-sets lost: %d and %d", stores[0].lost.Load(), stores[1].lost.Load())
	require.Positive(t, lost, "the indexers never raced for the same counter")

	shared.requireCountedThrough(216, certHash(216))
	single.run(single.indexer(3))
	require.Equal(t, single.counter(), shared.counter(), "two concurrent indexers count what one does")
}

func TestMongoChain_StallThenNothingPast(t *testing.T) {
	client := setupTestClient(t)
	c := newChain(t, client, "stall")
	c.block(7, nil, genesisHash, 1)
	c.block(8, genesisHash, certHash(8), 2)
	c.block(9, certHash(8), certHash(9), 1)
	c.block(10, certHash(99), certHash(10), 3) // does not follow 9
	c.block(11, certHash(10), certHash(11), 2)
	c.block(12, certHash(11), certHash(12), 0)

	ix := c.indexer(10_000)
	c.run(ix)
	ctr := c.counter()
	require.Equal(t, int64(9), ctr.CountedThroughBlock.Int64(), "the walk stops before the block that does not link")
	require.Equal(t, uint64(4), ctr.Count)
	require.Equal(t, certHash(9), ctr.RootHash)
	require.NotNil(t, ix.Status().StalledBefore)
	require.Equal(t, int64(10), ix.Status().StalledBefore.Int64())

	c.block(13, certHash(12), certHash(13), 2)
	c.block(14, certHash(13), certHash(14), 0)
	c.run(ix)
	require.Equal(t, ctr, c.counter(), "nothing past the stall is counted")
	require.Equal(t, int64(10), ix.Status().StalledBefore.Int64())
}

func TestMongoChain_UndecodableCertificateStalls(t *testing.T) {
	client := setupTestClient(t)
	c := newChain(t, client, "undecodable")
	c.block(7, nil, genesisHash, 1)
	c.block(8, genesisHash, certHash(8), 2)
	c.block(9, certHash(8), certHash(9), 1)
	c.block(10, certHash(9), certHash(10), 3)
	c.block(11, certHash(10), certHash(11), 2)
	// Block 10's stored certificate is not hex.
	ten, err := primitive.ParseDecimal128("10")
	require.NoError(t, err)
	res, err := c.db.Collection("blocks").UpdateOne(c.ctx, bson.M{"index": ten}, bson.M{"$set": bson.M{"unicityCertificate": "not hex"}})
	require.NoError(t, err)
	require.Equal(t, int64(1), res.MatchedCount)

	var logs syncBuffer
	ix := commitmentcount.NewIndexer(c.counts, c.blocks.GetLatestNumber, commitmentcount.Options{PageSize: 10_000},
		&logger.Logger{Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	c.run(ix)

	ctr := c.counter()
	require.Equal(t, int64(9), ctr.CountedThroughBlock.Int64(), "the walk counts through the block before")
	require.Equal(t, uint64(4), ctr.Count)
	require.Equal(t, certHash(9), ctr.RootHash)
	require.NotNil(t, ix.Status().StalledBefore)
	require.Equal(t, int64(10), ix.Status().StalledBefore.Int64(), "and stalls before the block with the unreadable certificate")
	require.Contains(t, logs.String(), "block=10")
	require.Contains(t, logs.String(), "the block has no readable unicity certificate")
}

// syncBuffer is a bytes.Buffer safe for concurrent writes and reads.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestMongoChain_BackfillTiming(t *testing.T) {
	const blocks = 20_000
	client := setupTestClient(t)
	c := newChain(t, client, "timing")

	// Bulk insert for speed; the block documents are the ones Store writes.
	docs := make([]interface{}, 0, blocks)
	var prev []byte
	for n := int64(1); n <= blocks; n++ {
		b := c.newBlock(n, proposalOf(n), ucBytes(t, prev, certHash(n)))
		b.Finalized = true
		b.Status = models.FinalityStatusFinalized
		doc, err := b.ToBSON()
		require.NoError(t, err)
		docs = append(docs, doc)
		prev = certHash(n)
	}
	_, err := c.db.Collection("blocks").InsertMany(c.ctx, docs)
	require.NoError(t, err)
	var records []*models.AggregatorRecord
	for n := int64(10); n <= blocks; n += 10 {
		records = append(records, c.newRecords(n, proposalOf(n), 1)...)
	}
	require.NoError(t, c.records.StoreBatch(c.ctx, records))
	want := uint64(len(records))
	require.Equal(t, int64(blocks), c.latest())

	ix := c.indexer(10_000)
	start := time.Now()
	steps := c.run(ix)
	took := time.Since(start)
	t.Logf("backfill from genesis through %d blocks (%d records) took %s in %d steps", blocks, want, took, steps)

	ctr := c.counter()
	require.Equal(t, int64(blocks), ctr.CountedThroughBlock.Int64())
	require.Equal(t, want, ctr.Count)
	require.True(t, bytes.Equal(certHash(blocks), ctr.RootHash))
	require.Less(t, took, 60*time.Second)
}
