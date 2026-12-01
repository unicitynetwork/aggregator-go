package mongodb

import (
	"bytes"
	"context"
	"fmt"
	"math/big"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/event"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/unicitynetwork/aggregator-go/internal/commitmentcount"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

func ccBig(n int64) *api.BigInt { return api.NewBigInt(big.NewInt(n)) }

func ccHash(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }

func TestCommitmentCount_GetAbsent(t *testing.T) {
	s := NewCommitmentCountStorage(setupTestDB(t))
	got, err := s.Get(context.Background())
	require.NoError(t, err)
	require.Nil(t, got)
}

func TestCommitmentCount_CreateOnce(t *testing.T) {
	ctx := context.Background()
	s := NewCommitmentCountStorage(setupTestDB(t))

	created, err := s.Create(ctx, commitmentcount.Counter{CountedThroughBlock: ccBig(7), RootHash: ccHash(0), Count: 0})
	require.NoError(t, err)
	require.True(t, created)

	created, err = s.Create(ctx, commitmentcount.Counter{CountedThroughBlock: ccBig(12), RootHash: ccHash(1), Count: 99})
	require.NoError(t, err)
	require.False(t, created)

	got, err := s.Get(ctx)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, "7", got.CountedThroughBlock.String())
	require.Equal(t, ccHash(0), got.RootHash)
	require.Equal(t, uint64(0), got.Count)
}

func TestCommitmentCount_CountAboveInt64Refused(t *testing.T) {
	s := NewCommitmentCountStorage(setupTestDB(t))
	_, err := s.Create(context.Background(), commitmentcount.Counter{CountedThroughBlock: ccBig(7), RootHash: ccHash(0), Count: 1 << 63})
	require.Error(t, err)
}

func TestCommitmentCount_AdvanceCAS(t *testing.T) {
	ctx := context.Background()
	s := NewCommitmentCountStorage(setupTestDB(t))
	created, err := s.Create(ctx, commitmentcount.Counter{CountedThroughBlock: ccBig(7), RootHash: ccHash(0)})
	require.NoError(t, err)
	require.True(t, created)

	ok, err := s.Advance(ctx, ccBig(7), commitmentcount.Counter{CountedThroughBlock: ccBig(9), RootHash: ccHash(9), Count: 5})
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = s.Advance(ctx, ccBig(7), commitmentcount.Counter{CountedThroughBlock: ccBig(10), RootHash: ccHash(10), Count: 8})
	require.NoError(t, err)
	require.False(t, ok)

	got, err := s.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, "9", got.CountedThroughBlock.String())
	require.Equal(t, ccHash(9), got.RootHash)
	require.Equal(t, uint64(5), got.Count)
}

func TestCommitmentCount_FinalizedLinksAfter(t *testing.T) {
	ctx := context.Background()
	db := setupTestDB(t)
	s := NewCommitmentCountStorage(db)
	bs := NewBlockStorage(db)

	for _, n := range []int64{7, 8, 9, 10} {
		b := createTestBlock(ccBig(n))
		b.Finalized = n != 9
		b.ProposalID = fmt.Sprintf("p%d", n)
		b.UnicityCertificate = api.HexBytes(fmt.Sprintf("uc%d", n))
		if n == 8 {
			b.PartitionView = api.HexBytes("a large partition view")
		}
		require.NoError(t, bs.Store(ctx, b))
	}

	links, err := s.FinalizedLinksAfter(ctx, nil, ccBig(10), 10)
	require.NoError(t, err)
	require.Len(t, links, 3)
	for i, n := range []int64{7, 8, 10} {
		require.Equal(t, fmt.Sprint(n), links[i].Number.String())
		require.Equal(t, fmt.Sprintf("p%d", n), links[i].ProposalID)
		require.Equal(t, []byte(fmt.Sprintf("uc%d", n)), links[i].UnicityCertificate)
	}

	links, err = s.FinalizedLinksAfter(ctx, ccBig(8), ccBig(10), 1)
	require.NoError(t, err)
	require.Len(t, links, 1)
	require.Equal(t, "10", links[0].Number.String())

	links, err = s.FinalizedLinksAfter(ctx, nil, ccBig(8), 10)
	require.NoError(t, err)
	require.Len(t, links, 2, "through is inclusive and bounds the read")
}

// A certificate that cannot be read comes back empty, so the walk stalls
// before that block; only a block whose number cannot be read fails the page.
func TestCommitmentCount_FinalizedLinksAfterUndecodableCertificate(t *testing.T) {
	ctx := context.Background()
	db := setupTestDB(t)
	s := NewCommitmentCountStorage(db)
	bs := NewBlockStorage(db)

	for _, n := range []int64{7, 8, 9, 10} {
		b := createTestBlock(ccBig(n))
		b.Finalized = true
		b.ProposalID = fmt.Sprintf("p%d", n)
		b.UnicityCertificate = api.HexBytes(fmt.Sprintf("uc%d", n))
		require.NoError(t, bs.Store(ctx, b))
	}
	blocks := db.Collection(blockCollection)
	setCert := func(n int64, v any) {
		t.Helper()
		res, err := blocks.UpdateOne(ctx, bson.M{"index": bigIntToDecimal128(ccBig(n))}, bson.M{"$set": bson.M{"unicityCertificate": v}})
		require.NoError(t, err)
		require.Equal(t, int64(1), res.MatchedCount)
	}
	setCert(8, "zz not hex")
	setCert(9, int32(42)) // not a string at all

	links, err := s.FinalizedLinksAfter(ctx, nil, ccBig(10), 10)
	require.NoError(t, err, "an unreadable certificate does not fail the page")
	require.Len(t, links, 4)
	for i, n := range []int64{7, 8, 9, 10} {
		require.Equal(t, fmt.Sprint(n), links[i].Number.String())
		require.Equal(t, fmt.Sprintf("p%d", n), links[i].ProposalID)
	}
	require.Equal(t, []byte("uc7"), links[0].UnicityCertificate)
	require.Empty(t, links[1].UnicityCertificate, "block 8's certificate is not hex")
	require.Empty(t, links[2].UnicityCertificate, "block 9's certificate is not a string")
	require.Equal(t, []byte("uc10"), links[3].UnicityCertificate)

	// An index that is not a Decimal128 cannot be placed: the page fails.
	_, err = blocks.InsertOne(ctx, bson.M{"index": int64(11), "finalized": true, "proposalId": "p11", "unicityCertificate": "00"})
	require.NoError(t, err)
	_, err = s.FinalizedLinksAfter(ctx, ccBig(10), ccBig(12), 10)
	require.ErrorContains(t, err, "failed to decode block link")
}

func TestCommitmentCount_CountRecordsByBlockProposal(t *testing.T) {
	ctx := context.Background()
	db := setupTestDB(t)
	s := NewCommitmentCountStorage(db)
	rs := NewAggregatorRecordStorage(db)

	seq := 0
	var records []*models.AggregatorRecord
	add := func(block int64, proposal string, n int) {
		for i := 0; i < n; i++ {
			seq++
			r := createTestAggregatorRecord(fmt.Sprintf("%x", seq), block, int64(i))
			r.ProposalID = proposal
			records = append(records, r)
		}
	}
	add(8, "p1", 3)
	add(8, "p0", 2)
	add(9, "p2", 1)
	add(11, "p3", 4)
	add(10, "", 2)
	require.NoError(t, rs.StoreBatch(ctx, records))

	got, err := s.CountRecordsByBlockProposal(ctx, ccBig(7), ccBig(10))
	require.NoError(t, err)
	require.Equal(t, map[commitmentcount.BlockProposal]uint64{
		{Block: "8", ProposalID: "p1"}: 3,
		{Block: "8", ProposalID: "p0"}: 2,
		{Block: "9", ProposalID: "p2"}: 1,
		{Block: "10", ProposalID: ""}:  2,
	}, got)

	got, err = s.CountRecordsByBlockProposal(ctx, ccBig(8), ccBig(9))
	require.NoError(t, err)
	require.Equal(t, map[commitmentcount.BlockProposal]uint64{{Block: "9", ProposalID: "p2"}: 1}, got, "after is exclusive")
}

// The link read and the record count carry a server time limit below the
// default 30 s socket timeout, so the server stops a query the client has
// given up on instead of scanning on.
func TestCommitmentCount_ReadsCarryServerTimeLimit(t *testing.T) {
	var mu sync.Mutex
	maxTimeMS := map[string][]int64{} // command name -> maxTimeMS sent, -1 when absent
	monitor := &event.CommandMonitor{Started: func(_ context.Context, e *event.CommandStartedEvent) {
		if e.CommandName != "find" && e.CommandName != "aggregate" {
			return
		}
		v, ok := e.Command.Lookup("maxTimeMS").AsInt64OK()
		if !ok {
			v = -1
		}
		mu.Lock()
		maxTimeMS[e.CommandName] = append(maxTimeMS[e.CommandName], v)
		mu.Unlock()
	}}
	s := NewCommitmentCountStorage(setupAggregatorRecordTestDBWithOptions(t, options.Client().SetMonitor(monitor)))
	ctx := context.Background()

	_, err := s.FinalizedLinksAfter(ctx, nil, ccBig(10), 10)
	require.NoError(t, err)
	_, err = s.CountRecordsByBlockProposal(ctx, nil, ccBig(10))
	require.NoError(t, err)

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, map[string][]int64{"find": {20_000}, "aggregate": {20_000}}, maxTimeMS)
}
