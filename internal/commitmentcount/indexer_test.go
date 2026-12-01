package commitmentcount

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"math/big"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"github.com/unicitynetwork/bft-go-base/types"

	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/metrics"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// --- fakes and helpers ---

// fakeStore keeps a chain of finalized block links, a record-count map and
// the counter, and records how the indexer called it.
type fakeStore struct {
	mu      sync.Mutex
	links   []BlockLink // ascending by number
	records map[BlockProposal]uint64
	counter *Counter

	calls        int
	linkLimits   []int
	linkThrough  []*api.BigInt
	countAfter   []*api.BigInt
	countThrough []*api.BigInt
	countErr     error            // when set, CountRecordsByBlockProposal fails with it
	advances     [][2]*api.BigInt // successful (from, to)

	// beforeAdvance, when set, runs once (without the lock) before Advance
	// compares: it lets a test move the counter as a competing indexer would.
	beforeAdvance func()
	advanceLoses  bool
}

func newFakeStore(links ...BlockLink) *fakeStore {
	return &fakeStore{links: links, records: map[BlockProposal]uint64{}}
}

func (s *fakeStore) addRecords(block int64, proposalID string, n uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records[BlockProposal{Block: big.NewInt(block).String(), ProposalID: proposalID}] += n
}

func (s *fakeStore) addLink(l BlockLink) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.links = append(s.links, l)
	sort.Slice(s.links, func(i, j int) bool { return s.links[i].Number.Cmp(s.links[j].Number.Int) < 0 })
}

func (s *fakeStore) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func (s *fakeStore) current() *Counter {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.counter == nil {
		return nil
	}
	c := *s.counter
	return &c
}

func (s *fakeStore) Get(_ context.Context) (*Counter, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.counter == nil {
		return nil, nil
	}
	c := *s.counter
	return &c, nil
}

func (s *fakeStore) Create(_ context.Context, c Counter) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.counter != nil {
		return false, nil
	}
	s.counter = &c
	return true, nil
}

func (s *fakeStore) Advance(_ context.Context, from *api.BigInt, to Counter) (bool, error) {
	s.mu.Lock()
	hook := s.beforeAdvance
	s.beforeAdvance = nil
	s.mu.Unlock()
	if hook != nil {
		hook()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.advanceLoses || s.counter == nil || s.counter.CountedThroughBlock.Cmp(from.Int) != 0 {
		return false, nil
	}
	s.counter = &to
	s.advances = append(s.advances, [2]*api.BigInt{from, to.CountedThroughBlock})
	return true, nil
}

func (s *fakeStore) FinalizedLinksAfter(_ context.Context, after, through *api.BigInt, limit int) ([]BlockLink, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	s.linkLimits = append(s.linkLimits, limit)
	s.linkThrough = append(s.linkThrough, through)
	var out []BlockLink
	for _, l := range s.links {
		if len(out) == limit {
			break
		}
		if (after == nil || l.Number.Cmp(after.Int) > 0) && l.Number.Cmp(through.Int) <= 0 {
			out = append(out, l)
		}
	}
	return out, nil
}

func (s *fakeStore) CountRecordsByBlockProposal(_ context.Context, after, through *api.BigInt) (map[BlockProposal]uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	s.countAfter = append(s.countAfter, after)
	s.countThrough = append(s.countThrough, through)
	if s.countErr != nil {
		return nil, s.countErr
	}
	out := map[BlockProposal]uint64{}
	for k, n := range s.records {
		b, ok := new(big.Int).SetString(k.Block, 10)
		if !ok {
			panic("bad block key " + k.Block)
		}
		if (after == nil || b.Cmp(after.Int) > 0) && b.Cmp(through.Int) <= 0 {
			out[k] = n
		}
	}
	return out, nil
}

// latestFn is a LatestFinalized that reports n and counts its calls.
type latestFn struct {
	mu    sync.Mutex
	n     int64
	calls int
}

func (l *latestFn) get(_ context.Context) (*api.BigInt, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls++
	return bi(l.n), nil
}

func (l *latestFn) set(n int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.n = n
}

func bi(n int64) *api.BigInt { return api.NewBigInt(big.NewInt(n)) }

func hash(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }

var h0, h1, h2, h3, h9 = hash(0), hash(1), hash(2), hash(3), hash(9)

func uc(t *testing.T, prev, h []byte) []byte {
	t.Helper()
	raw, err := types.Cbor.Marshal(&types.UnicityCertificate{
		Version: 1,
		InputRecord: &types.InputRecord{
			Version:      1,
			RoundNumber:  1,
			PreviousHash: prev,
			Hash:         h,
		},
	})
	require.NoError(t, err)
	return raw
}

func proposal(n int64) string { return "proposal-" + big.NewInt(n).String() }

func link(t *testing.T, n int64, prev, h []byte) BlockLink {
	t.Helper()
	return BlockLink{Number: bi(n), ProposalID: proposal(n), UnicityCertificate: uc(t, prev, h)}
}

// recordingHandler collects log records.
type recordingHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *recordingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *recordingHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r.Clone())
	return nil
}
func (h *recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *recordingHandler) WithGroup(string) slog.Handler      { return h }

func (h *recordingHandler) warnings() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []string
	for _, r := range h.records {
		if r.Level < slog.LevelWarn {
			continue
		}
		var sb strings.Builder
		sb.WriteString(r.Message)
		r.Attrs(func(a slog.Attr) bool {
			sb.WriteString(" " + a.Key + "=" + a.Value.String())
			return true
		})
		out = append(out, sb.String())
	}
	return out
}

func testLogger(t *testing.T) *logger.Logger {
	t.Helper()
	log, err := logger.New("error", "text", "stdout", false)
	require.NoError(t, err)
	return log
}

func newTestIndexer(t *testing.T, store Store, latest *latestFn, pageSize int) *Indexer {
	t.Helper()
	return NewIndexer(store, latest.get, Options{PageSize: pageSize}, testLogger(t))
}

func requireCounter(t *testing.T, s *fakeStore, through int64, rootHash []byte, count uint64) {
	t.Helper()
	c := s.current()
	require.NotNil(t, c, "no counter written")
	require.Equal(t, big.NewInt(through).String(), c.CountedThroughBlock.String(), "countedThroughBlock")
	require.Equal(t, rootHash, c.RootHash, "rootHash")
	require.Equal(t, count, c.Count, "count")
}

func requireBig(t *testing.T, want int64, got *api.BigInt, what string) {
	t.Helper()
	require.NotNil(t, got, what)
	require.Equal(t, big.NewInt(want).String(), got.String(), what)
}

// --- tests ---

func TestStep_GenesisThenAdvance(t *testing.T) {
	ctx := context.Background()
	s := newFakeStore(link(t, 7, nil, h0), link(t, 8, h0, h0), link(t, 9, h0, h1))
	s.addRecords(8, proposal(8), 2)
	s.addRecords(9, proposal(9), 3)
	latest := &latestFn{n: 9}
	ix := newTestIndexer(t, s, latest, 100)

	n, err := ix.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	requireCounter(t, s, 9, h1, 5)
	require.Empty(t, s.advances, "genesis creates the counter, it does not advance one")
	require.Len(t, s.countAfter, 1)
	requireBig(t, 6, s.countAfter[0], "genesis counts records after the first link's number minus one")

	st := ix.Status()
	requireBig(t, 9, st.CountedThroughBlock, "status counter")
	requireBig(t, 9, st.LatestFinalized, "status latest")
	require.Nil(t, st.StalledBefore)

	n, err = ix.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, n, "nothing past latest")
	requireCounter(t, s, 9, h1, 5)

	s.addLink(link(t, 10, h1, h2))
	s.addRecords(10, proposal(10), 4)
	latest.set(10)
	n, err = ix.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	requireCounter(t, s, 10, h2, 9)
	require.Len(t, s.advances, 1)
	requireBig(t, 9, s.advances[0][0], "advance compares against the counter it read")
	requireBig(t, 9, s.countAfter[len(s.countAfter)-1], "records are counted after the counter block")
}

func TestStep_StepsOverGapOnSignedLink(t *testing.T) {
	ctx := context.Background()
	s := newFakeStore(link(t, 7, nil, h0), link(t, 8, h0, h1), link(t, 11, h1, h2))
	s.addRecords(8, proposal(8), 2)
	s.addRecords(10, "abandoned", 4)
	s.addRecords(11, "abandoned", 6)
	s.addRecords(11, proposal(11), 3)
	ix := newTestIndexer(t, s, &latestFn{n: 11}, 100)

	n, err := ix.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	requireCounter(t, s, 11, h2, 5)
	require.Nil(t, ix.Status().StalledBefore)
}

func TestStep_StallsOnLinkMismatch(t *testing.T) {
	ctx := context.Background()
	s := newFakeStore(link(t, 7, nil, h0), link(t, 8, h0, h1), link(t, 11, h2, h3))
	s.addRecords(7, proposal(7), 1)
	s.addRecords(8, proposal(8), 2)
	s.addRecords(11, proposal(11), 3)
	ix := newTestIndexer(t, s, &latestFn{n: 11}, 100)

	n, err := ix.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, n)
	requireCounter(t, s, 8, h1, 3)
	requireBig(t, 11, ix.Status().StalledBefore, "stalled before")
	requireBig(t, 8, ix.Status().CountedThroughBlock, "status counter")
	require.Equal(t, []int{100}, s.linkLimits)

	n, err = ix.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, n)
	require.Equal(t, []int{100, 1}, s.linkLimits, "a stalled walk reads one block per step")
	requireCounter(t, s, 8, h1, 3)
	requireBig(t, 11, ix.Status().StalledBefore, "still stalled")
}

func TestStep_CountsOnlyTheLinkedPrefix(t *testing.T) {
	ctx := context.Background()
	s := newFakeStore(link(t, 7, nil, h0), link(t, 8, h0, h1), link(t, 11, h2, h3))
	ix := newTestIndexer(t, s, &latestFn{n: 11}, 100)

	_, err := ix.Step(ctx)
	require.NoError(t, err)
	require.Len(t, s.countThrough, 1)
	requireBig(t, 8, s.countThrough[0], "records counted through the last block that links")

	_, err = ix.Step(ctx)
	require.NoError(t, err)
	requireBig(t, 11, ix.Status().StalledBefore, "still stalled")
	require.Len(t, s.countThrough, 1, "a stalled step whose only block does not link reads no records")
}

func TestStep_StallIsRecordedWhenCountingFails(t *testing.T) {
	ctx := context.Background()
	s := newFakeStore(link(t, 7, nil, h0), link(t, 8, h0, h1), link(t, 11, h2, h3))
	s.countErr = errors.New("count timed out")
	ix := newTestIndexer(t, s, &latestFn{n: 11}, 100)

	n, err := ix.Step(ctx)
	require.Error(t, err)
	require.Equal(t, 0, n)
	require.Nil(t, s.current(), "a step whose count fails writes nothing")
	requireBig(t, 11, ix.Status().StalledBefore, "the block that does not link is recorded before records are read")
}

func TestStep_StallClearsWhenLinkResolves(t *testing.T) {
	ctx := context.Background()
	s := newFakeStore(link(t, 7, nil, h0), link(t, 8, h0, h1), link(t, 11, h2, h3))
	s.addRecords(9, proposal(9), 4)
	s.addRecords(11, proposal(11), 3)
	ix := newTestIndexer(t, s, &latestFn{n: 11}, 100)

	_, err := ix.Step(ctx)
	require.NoError(t, err)
	requireBig(t, 11, ix.Status().StalledBefore, "stalled before")

	// The missing link shows up: 9 follows 8 and 11 follows 9.
	s.addLink(link(t, 9, h1, h2))
	n, err := ix.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, 1, s.linkLimits[len(s.linkLimits)-1])
	requireCounter(t, s, 9, h2, 4)
	require.Nil(t, ix.Status().StalledBefore, "a fully accepted read clears the stall")

	n, err = ix.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, 100, s.linkLimits[len(s.linkLimits)-1], "full pages again")
	requireCounter(t, s, 11, h3, 7)
}

func TestStep_LowestNotGenesis(t *testing.T) {
	ctx := context.Background()
	s := newFakeStore(link(t, 7, h9, h0), link(t, 8, h0, h1))
	s.addRecords(7, proposal(7), 1)
	ix := newTestIndexer(t, s, &latestFn{n: 8}, 100)

	n, err := ix.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, n)
	require.Nil(t, s.current(), "no counter without a genesis block")
	requireBig(t, 7, ix.Status().StalledBefore, "stalled before the lowest block")
	require.Nil(t, ix.Status().CountedThroughBlock)
}

func TestStep_UndecodableCertificateStalls(t *testing.T) {
	noIR, err := types.Cbor.Marshal(&types.UnicityCertificate{Version: 1})
	require.NoError(t, err)
	for name, raw := range map[string][]byte{
		"garbage":         {0xde, 0xad, 0xbe, 0xef},
		"empty":           nil,
		"no input record": noIR,
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			bad := BlockLink{Number: bi(9), ProposalID: proposal(9), UnicityCertificate: raw}
			s := newFakeStore(link(t, 7, nil, h0), link(t, 8, h0, h1), bad, link(t, 10, h1, h2))
			s.addRecords(8, proposal(8), 2)
			s.addRecords(9, proposal(9), 5)
			ix := newTestIndexer(t, s, &latestFn{n: 10}, 100)

			n, err := ix.Step(ctx)
			require.NoError(t, err)
			require.Equal(t, 2, n)
			requireCounter(t, s, 8, h1, 2)
			requireBig(t, 9, ix.Status().StalledBefore, "stalled before")
		})
	}
}

func TestStep_EmptyProposalIDStalls(t *testing.T) {
	ctx := context.Background()
	noProposal := link(t, 9, h1, h2)
	noProposal.ProposalID = ""
	s := newFakeStore(link(t, 7, nil, h0), link(t, 8, h0, h1), noProposal, link(t, 10, h2, h3))
	s.addRecords(8, proposal(8), 2)
	s.addRecords(9, "", 5)
	ix := newTestIndexer(t, s, &latestFn{n: 10}, 100)

	n, err := ix.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, n)
	requireCounter(t, s, 8, h1, 2)
	requireBig(t, 9, ix.Status().StalledBefore, "stalled before")
}

// A chain reset that dropped the chain collections but kept the counter
// leaves it ahead of the new head. The walk stalls there, loudly, and moves
// only when the counter is deleted or the chain passes it.
func TestStep_CounterAheadOfLatestStalls(t *testing.T) {
	ctx := context.Background()
	s, want := linkedChain(t, 7, 9)
	s.counter = &Counter{CountedThroughBlock: bi(20), RootHash: h0, Count: 50} // the old chain's
	h := &recordingHandler{}
	latest := &latestFn{n: 9}
	ix := NewIndexer(s, latest.get, Options{PageSize: 100}, &logger.Logger{Logger: slog.New(h)})
	clock := newTestClock()
	ix.now = clock.Now

	n, err := ix.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, n)
	requireCounter(t, s, 20, h0, 50)
	require.Empty(t, s.linkLimits, "no block is read past a counter ahead of the head")
	requireBig(t, 21, ix.Status().StalledBefore, "stalled before the block after the counter")
	ix.setGauges()
	require.Equal(t, float64(1), testutil.ToFloat64(metrics.CommitmentCountStalled), "stalled gauge")
	warns := h.atLevel(slog.LevelWarn)
	require.Len(t, warns, 1)
	require.Equal(t, "21", attr(warns[0], "block"))
	reason := attr(warns[0], "reason")
	require.Contains(t, reason, "counter is ahead of the latest finalized block")
	require.Contains(t, reason, "20", "the reason names the counter's block")
	require.Contains(t, reason, "9", "the reason names the latest finalized block")

	clock.Add(time.Minute)
	n, err = ix.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, n)
	errs := h.atLevel(slog.LevelError)
	require.Len(t, errs, 1, "an error once the stall has lasted a minute")
	require.Contains(t, attr(errs[0], "reason"), "counter is ahead of the latest finalized block")
	requireCounter(t, s, 20, h0, 50)

	// The new chain passes the old height: the link check decides, and block
	// 21 does not follow the old chain's block 20.
	want += appendLinked(t, s, 10, 21)
	latest.set(21)
	n, err = ix.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, n)
	requireCounter(t, s, 20, h0, 50)
	requireBig(t, 21, ix.Status().StalledBefore, "still stalled")
	require.Equal(t, []int{1}, s.linkLimits, "the link check read block 21")

	// Deleting the counter rebuilds it from genesis.
	s.mu.Lock()
	s.counter = nil
	s.mu.Unlock()
	for {
		n, err := ix.Step(ctx)
		require.NoError(t, err)
		if n == 0 {
			break
		}
	}
	requireCounter(t, s, 21, hash(21), want)
	require.Nil(t, ix.Status().StalledBefore)
}

// The counter is read before the head. The head only grows and the counter
// only advances to finalized blocks, so a block finalized and counted by
// another indexer between the two reads must not look like a counter ahead
// of the head.
func TestStep_ReadsCounterBeforeLatest(t *testing.T) {
	ctx := context.Background()
	s, _ := linkedChain(t, 7, 11)
	s.counter = &Counter{CountedThroughBlock: bi(10), RootHash: hash(10), Count: 7}
	h := &recordingHandler{}
	latest := &latestFn{n: 10}
	raced := false
	head := func(ctx context.Context) (*api.BigInt, error) {
		n, err := latest.get(ctx)
		if !raced {
			raced = true
			// Right after this read, block 11 finalizes and another indexer counts it.
			latest.set(11)
			s.mu.Lock()
			s.counter = &Counter{CountedThroughBlock: bi(11), RootHash: hash(11), Count: 9}
			s.mu.Unlock()
		}
		return n, err
	}
	ix := NewIndexer(s, head, Options{PageSize: 100}, &logger.Logger{Logger: slog.New(h)})

	n, err := ix.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, n)
	require.Nil(t, ix.Status().StalledBefore, "a counter read before the head is never ahead of it")
	require.Empty(t, h.warnings())
}

func TestStep_CounterWithoutFinalizedBlockStalls(t *testing.T) {
	ctx := context.Background()
	s := newFakeStore()
	s.counter = &Counter{CountedThroughBlock: bi(20), RootHash: h0, Count: 50}
	h := &recordingHandler{}
	none := func(context.Context) (*api.BigInt, error) { return nil, nil }
	ix := NewIndexer(s, none, Options{PageSize: 100}, &logger.Logger{Logger: slog.New(h)})

	n, err := ix.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, n)
	requireCounter(t, s, 20, h0, 50)
	requireBig(t, 21, ix.Status().StalledBefore, "stalled before the block after the counter")
	warns := h.atLevel(slog.LevelWarn)
	require.Len(t, warns, 1)
	require.Contains(t, attr(warns[0], "reason"), "counter is ahead of the latest finalized block")
}

func TestStep_NeverPassesLatest(t *testing.T) {
	ctx := context.Background()
	s := newFakeStore(link(t, 7, nil, h0), link(t, 8, h0, h1), link(t, 9, h1, h2), link(t, 10, h2, h3))
	s.addRecords(9, proposal(9), 2)
	s.addRecords(10, proposal(10), 7)
	ix := newTestIndexer(t, s, &latestFn{n: 9}, 100)

	n, err := ix.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.Len(t, s.linkThrough, 1)
	requireBig(t, 9, s.linkThrough[0], "links are read through latest")
	requireCounter(t, s, 9, h2, 2)
	requireBig(t, 9, ix.Status().LatestFinalized, "status latest")

	n, err = ix.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, n)
	require.Len(t, s.linkThrough, 1, "no read once the counter is at latest")
}

func TestStep_LostRaceDoesNotCount(t *testing.T) {
	ctx := context.Background()
	s := newFakeStore(link(t, 7, nil, h0), link(t, 8, h0, h1), link(t, 9, h1, h2), link(t, 10, h2, h3))
	s.addRecords(9, proposal(9), 2)
	s.addRecords(10, proposal(10), 3)
	s.counter = &Counter{CountedThroughBlock: bi(8), RootHash: h1, Count: 4}
	s.advanceLoses = true
	ix := newTestIndexer(t, s, &latestFn{n: 10}, 100)

	n, err := ix.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, n)
	requireCounter(t, s, 8, h1, 4)
	requireBig(t, 8, ix.Status().CountedThroughBlock, "status keeps the last known counter")
}

func TestStep_CompetingIndexerCountsOnce(t *testing.T) {
	ctx := context.Background()
	s := newFakeStore(link(t, 7, nil, h0), link(t, 8, h0, h1), link(t, 9, h1, h2), link(t, 10, h2, h3))
	s.addRecords(9, proposal(9), 2)
	s.addRecords(10, proposal(10), 3)
	s.counter = &Counter{CountedThroughBlock: bi(8), RootHash: h1, Count: 4}
	latest := &latestFn{n: 10}
	old := newTestIndexer(t, s, latest, 100)
	next := newTestIndexer(t, s, latest, 100)

	// Both read the counter at 8; the other indexer advances first.
	var otherN int
	s.beforeAdvance = func() {
		var err error
		otherN, err = next.Step(ctx)
		require.NoError(t, err)
	}
	n, err := old.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, otherN)
	require.Equal(t, 0, n, "the losing compare-and-set counts nothing")
	requireCounter(t, s, 10, h3, 9)
	require.Len(t, s.advances, 1)

	n, err = old.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, n)
	requireCounter(t, s, 10, h3, 9)
	requireBig(t, 10, old.Status().CountedThroughBlock, "the next step re-reads the winner's counter")
}

func TestStep_PagesBounded(t *testing.T) {
	ctx := context.Background()
	s := newFakeStore(link(t, 7, nil, h0), link(t, 8, h0, h1), link(t, 9, h1, h2), link(t, 10, h2, h3), link(t, 11, h3, h9))
	var want uint64
	for b := int64(7); b <= 11; b++ {
		s.addRecords(b, proposal(b), uint64(b))
		want += uint64(b)
	}
	ix := newTestIndexer(t, s, &latestFn{n: 11}, 2)

	for _, wantN := range []int{2, 2, 1} {
		n, err := ix.Step(ctx)
		require.NoError(t, err)
		require.Equal(t, wantN, n)
	}
	n, err := ix.Step(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, n)

	requireCounter(t, s, 11, h9, want)
	require.Equal(t, []int{2, 2, 2}, s.linkLimits)
	require.Len(t, s.advances, 2)
	for _, a := range s.advances {
		span := new(big.Int).Sub(a[1].Int, a[0].Int)
		require.LessOrEqual(t, span.Int64(), int64(2), "advance %s -> %s", a[0], a[1])
	}
}

func TestStep_InactiveDoesNothing(t *testing.T) {
	s := newFakeStore(link(t, 7, nil, h0))
	latest := &latestFn{n: 7}
	ix := NewIndexer(s, latest.get, Options{PageSize: 100, Active: func(context.Context) bool { return false }}, testLogger(t))

	n, err := ix.Step(context.Background())
	require.NoError(t, err)
	require.Equal(t, 0, n)
	require.Zero(t, s.callCount(), "no store call")
	require.Zero(t, latest.calls, "no latest read")
	require.Nil(t, s.current())
}

func TestStep_StallLogRateLimited(t *testing.T) {
	ctx := context.Background()
	s := newFakeStore(link(t, 7, nil, h0), link(t, 8, h0, h1), link(t, 11, h2, h3))
	h := &recordingHandler{}
	ix := NewIndexer(s, (&latestFn{n: 11}).get, Options{PageSize: 100}, &logger.Logger{Logger: slog.New(h)})
	now := time.Unix(1_700_000_000, 0)
	ix.now = func() time.Time { return now }

	for i := 0; i < 3; i++ {
		_, err := ix.Step(ctx)
		require.NoError(t, err)
	}
	warnings := h.warnings()
	require.Len(t, warnings, 1, "one warning per block per minute")
	require.Contains(t, warnings[0], "block=11")
	require.Contains(t, warnings[0], "previous hash")

	now = now.Add(time.Minute)
	_, err := ix.Step(ctx)
	require.NoError(t, err)
	require.Len(t, h.warnings(), 2, "logged again after a minute")
}

func TestStatus_ConcurrentWithStep(t *testing.T) {
	ctx := context.Background()
	s := newFakeStore(link(t, 7, nil, h0))
	latest := &latestFn{n: 7}
	ix := newTestIndexer(t, s, latest, 1)

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
				st := ix.Status()
				if st.CountedThroughBlock != nil {
					_ = st.CountedThroughBlock.String()
				}
			}
		}
	}()
	for b := int64(8); b <= 40; b++ {
		s.addLink(link(t, b, h0, h0))
		latest.set(b)
		_, err := ix.Step(ctx)
		require.NoError(t, err)
	}
	close(done)
	wg.Wait()
	requireBig(t, 39, ix.Status().CountedThroughBlock, "one block per step")
}

func TestInputRecordHashes(t *testing.T) {
	prev, h, err := inputRecordHashes(uc(t, nil, h0))
	require.NoError(t, err)
	require.Empty(t, prev)
	require.Equal(t, h0, h)

	prev, h, err = inputRecordHashes(uc(t, h1, h2))
	require.NoError(t, err)
	require.Equal(t, h1, prev)
	require.Equal(t, h2, h)

	_, _, err = inputRecordHashes([]byte{0xde, 0xad})
	require.Error(t, err)

	noIR, err := types.Cbor.Marshal(&types.UnicityCertificate{Version: 1})
	require.NoError(t, err)
	_, _, err = inputRecordHashes(noIR)
	require.Error(t, err)
}
