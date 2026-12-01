package commitmentcount

import (
	"context"
	"encoding/hex"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/unicitynetwork/aggregator-go/internal/config"
	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/metrics"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// testClock is a settable clock safe to read from Run's goroutine.
type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock() *testClock { return &testClock{now: time.Unix(1_700_000_000, 0)} }

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// startRun runs ix.Run in a goroutine. The returned stop cancels it and fails
// the test unless Run returns promptly; it also runs at cleanup.
func startRun(t *testing.T, ix *Indexer) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		ix.Run(ctx)
	}()
	stop = func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("Run did not return after its context was cancelled")
		}
	}
	t.Cleanup(stop)
	return stop
}

// linkedChain returns a store holding blocks first..last, each linked to the
// one before it, with b-first records under each block's proposal, and the
// total it should count.
func linkedChain(t *testing.T, first, last int64) (*fakeStore, uint64) {
	t.Helper()
	s := newFakeStore()
	want := appendLinked(t, s, first, last)
	return s, want
}

// appendLinked appends blocks from..to to s, block first being genesis
// (empty previous hash) when from has no predecessor in s. Block n's
// certificate hash is hash(byte(n)). Returns the records it added.
func appendLinked(t *testing.T, s *fakeStore, from, to int64) uint64 {
	t.Helper()
	var added uint64
	for n := from; n <= to; n++ {
		var prev []byte
		s.mu.Lock()
		hasPrev := len(s.links) > 0
		s.mu.Unlock()
		if hasPrev {
			prev = hash(byte(n - 1))
		}
		s.addLink(link(t, n, prev, hash(byte(n))))
		k := uint64(n % 3)
		s.addRecords(n, proposal(n), k)
		added += k
	}
	return added
}

func counterThrough(s *fakeStore, n int64) func() bool {
	return func() bool {
		c := s.current()
		return c != nil && c.CountedThroughBlock.Int64() == n
	}
}

func (h *recordingHandler) atLevel(level slog.Level) []slog.Record {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []slog.Record
	for _, r := range h.records {
		if r.Level == level {
			out = append(out, r)
		}
	}
	return out
}

func attr(r slog.Record, key string) string {
	var v string
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == key {
			v = a.Value.String()
			return false
		}
		return true
	})
	return v
}

func TestEnabled(t *testing.T) {
	on := func() *config.Config {
		return &config.Config{
			BFT:             config.BFTConfig{Enabled: true},
			Sharding:        config.ShardingConfig{Mode: config.ShardingModeStandalone},
			CommitmentCount: config.CommitmentCountConfig{Enabled: true},
		}
	}
	for name, tc := range map[string]struct {
		edit func(*config.Config)
		want bool
	}{
		"standalone": {func(*config.Config) {}, true},
		"bft-shard":  {func(c *config.Config) { c.Sharding.Mode = config.ShardingModeBFTShard }, true},
		"parent":     {func(c *config.Config) { c.Sharding.Mode = config.ShardingModeParent }, false},
		"child":      {func(c *config.Config) { c.Sharding.Mode = config.ShardingModeChild }, false},
		"BFT off":    {func(c *config.Config) { c.BFT.Enabled = false }, false},
		"flag off":   {func(c *config.Config) { c.CommitmentCount.Enabled = false }, false},
		"bft-shard flag off": {func(c *config.Config) {
			c.Sharding.Mode = config.ShardingModeBFTShard
			c.CommitmentCount.Enabled = false
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := on()
			tc.edit(cfg)
			require.Equal(t, tc.want, Enabled(cfg))
		})
	}
	require.False(t, Enabled(nil))
}

func TestRun_NudgeAndSweep(t *testing.T) {
	t.Run("one nudge steps every page", func(t *testing.T) {
		s, want := linkedChain(t, 7, 12) // 6 blocks, 3 pages of 2
		latest := &latestFn{n: 12}
		ix := NewIndexer(s, latest.get, Options{PageSize: 2, SweepInterval: time.Hour}, testLogger(t))
		startRun(t, ix)

		time.Sleep(30 * time.Millisecond)
		require.Nil(t, s.current(), "Run waits for a wake before stepping")

		ix.Nudge()
		require.Eventually(t, counterThrough(s, 12), 5*time.Second, time.Millisecond)
		requireCounter(t, s, 12, hash(12), want)
		require.Equal(t, []int{2, 2, 2}, s.linkLimits, "three pages for one nudge, then no read past latest")
	})

	t.Run("nudge, sweep, cancel", func(t *testing.T) {
		s, want := linkedChain(t, 7, 12)
		latest := &latestFn{n: 12}
		ix := NewIndexer(s, latest.get, Options{PageSize: 2, SweepInterval: 10 * time.Millisecond}, testLogger(t))
		stop := startRun(t, ix)

		ix.Nudge()
		require.Eventually(t, counterThrough(s, 12), 5*time.Second, time.Millisecond)
		requireCounter(t, s, 12, hash(12), want)

		want += appendLinked(t, s, 13, 16)
		latest.set(16)
		require.Eventually(t, counterThrough(s, 16), 5*time.Second, time.Millisecond, "the sweep catches blocks appended without a nudge")
		requireCounter(t, s, 16, hash(16), want)

		stop()
		calls := s.callCount()
		time.Sleep(50 * time.Millisecond)
		require.Equal(t, calls, s.callCount(), "no step after Run returned")
	})
}

func TestNudge_NeverBlocks(t *testing.T) {
	s, _ := linkedChain(t, 7, 8)
	ix := NewIndexer(s, (&latestFn{n: 8}).get, Options{}, testLogger(t))
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 1000; i++ {
			ix.Nudge()
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Nudge blocked without a running Run")
	}
	require.Len(t, ix.nudge, 1, "pending nudges coalesce into one")
}

// gauges reads the commitment count gauges: block, lag, stalled.
func gauges() [3]float64 {
	return [3]float64{
		testutil.ToFloat64(metrics.CommitmentCountBlock),
		testutil.ToFloat64(metrics.CommitmentCountLagBlocks),
		testutil.ToFloat64(metrics.CommitmentCountStalled),
	}
}

func requireGauges(t *testing.T, block, lag, stalled float64) {
	t.Helper()
	want := [3]float64{block, lag, stalled}
	require.Eventually(t, func() bool { return gauges() == want }, 5*time.Second, time.Millisecond,
		"gauges (block, lag, stalled) want %v", want)
}

func TestRun_UpdatesGauges(t *testing.T) {
	s, _ := linkedChain(t, 7, 10)
	s.addLink(link(t, 11, h9, h9)) // does not link to 10
	latest := &latestFn{n: 11}
	ix := NewIndexer(s, latest.get, Options{PageSize: 100, SweepInterval: time.Hour}, testLogger(t))
	startRun(t, ix)

	ix.Nudge()
	requireGauges(t, 10, 1, 1)

	// A block that links replaces 11.
	s.mu.Lock()
	s.links = s.links[:len(s.links)-1]
	s.mu.Unlock()
	appendLinked(t, s, 11, 14)
	latest.set(14)
	ix.Nudge()
	requireGauges(t, 14, 0, 0)

	latest.set(20) // the head moves on before its blocks are readable
	ix.Nudge()
	requireGauges(t, 14, 6, 0)
}

// failingStore fails Get while fail is set.
type failingStore struct {
	*fakeStore
	fail     atomic.Bool
	failures atomic.Int32
}

func (s *failingStore) Get(ctx context.Context) (*Counter, error) {
	if s.fail.Load() {
		s.failures.Add(1)
		return nil, errors.New("mongo is down")
	}
	return s.fakeStore.Get(ctx)
}

// countFailingStore fails CountRecordsByBlockProposal while fail is set,
// after the page's link read has recorded its limit: a slow aggregation over
// a dense page, as the step sees it.
type countFailingStore struct {
	*fakeStore
	fail     atomic.Bool
	failures atomic.Int32
}

func (s *countFailingStore) CountRecordsByBlockProposal(ctx context.Context, after, through *api.BigInt) (map[BlockProposal]uint64, error) {
	if s.fail.Load() {
		s.failures.Add(1)
		return nil, errors.New("operation exceeded time limit")
	}
	return s.fakeStore.CountRecordsByBlockProposal(ctx, after, through)
}

// settle returns once Run has handled whatever woke it before the call. Run
// takes a nudge only between steps, so once the second of two nudges is
// taken, the first has been handled.
func settle(t *testing.T, ix *Indexer) {
	t.Helper()
	for i := 0; i < 2; i++ {
		ix.Nudge()
		require.Eventually(t, func() bool { return len(ix.nudge) == 0 }, 5*time.Second, time.Millisecond, "Run did not take a nudge")
	}
}

// requireFailures waits until failures reports n, then checks it stays there
// while Run handles two more nudges.
func requireFailures(t *testing.T, ix *Indexer, failures func() int32, n int32, msg string) {
	t.Helper()
	require.Eventually(t, func() bool { return failures() >= n }, 5*time.Second, time.Millisecond, msg)
	settle(t, ix)
	require.Equal(t, n, failures(), msg)
}

// retryAfter checks that, once the failure count has reached failed, Run
// does not step before wait has passed on the clock and steps once it has.
func retryAfter(t *testing.T, ix *Indexer, clock *testClock, failures func() int32, failed int32, wait time.Duration) {
	t.Helper()
	requireFailures(t, ix, failures, failed, "nudges right after a failed step do not step again")
	clock.Add(wait - time.Nanosecond)
	settle(t, ix)
	require.Equal(t, failed, failures(), "no step before the retry time (%s after the failure)", wait)
	clock.Add(time.Nanosecond)
	ix.Nudge()
	require.Eventually(t, func() bool { return failures() > failed }, 5*time.Second, time.Millisecond, "a nudge at the retry time (%s) steps", wait)
}

func TestRun_StepErrorWarnsAtMostOnceAMinuteAndRetries(t *testing.T) {
	inner, want := linkedChain(t, 7, 12)
	s := &failingStore{fakeStore: inner}
	s.fail.Store(true)
	failures := s.failures.Load
	h := &recordingHandler{}
	ix := NewIndexer(s, (&latestFn{n: 12}).get, Options{PageSize: 2, SweepInterval: 2 * time.Millisecond}, &logger.Logger{Logger: slog.New(h)})
	clock := newTestClock()
	ix.now = clock.Now
	startRun(t, ix)

	// retry lets the next attempt through: the backoff after failure k is
	// 2 ms << (k-1), under 2 s through the tenth failure, and the attempts
	// below stay within a minute of the warning before them.
	retry := func() {
		t.Helper()
		n := failures()
		settle(t, ix) // the failure's backoff is in place before the clock moves
		clock.Add(2 * time.Second)
		require.Eventually(t, func() bool { return failures() > n }, 5*time.Second, time.Millisecond)
	}

	require.Eventually(t, func() bool { return failures() >= 1 }, 5*time.Second, time.Millisecond)
	for i := 0; i < 4; i++ {
		retry()
	}
	warnings := h.warnings()
	require.Len(t, warnings, 1, "one warning a minute however often the step fails")
	require.Contains(t, warnings[0], "mongo is down")

	clock.Add(time.Minute)
	require.Eventually(t, func() bool { return len(h.warnings()) == 2 }, 5*time.Second, time.Millisecond, "warned again after a minute")
	for i := 0; i < 5; i++ {
		retry()
	}
	require.Len(t, h.warnings(), 2)

	s.fail.Store(false)
	settle(t, ix)
	clock.Add(maxRetryBackoff) // past any backoff
	require.Eventually(t, counterThrough(inner, 12), 5*time.Second, time.Millisecond, "a failed step is retried once its backoff has passed")
	requireCounter(t, inner, 12, hash(12), want)
	require.Empty(t, h.atLevel(slog.LevelError))
}

func TestRun_FailedStepBacksOff(t *testing.T) {
	t.Run("wakes wait for a retry time that doubles up to a minute", func(t *testing.T) {
		inner, _ := linkedChain(t, 7, 12)
		s := &failingStore{fakeStore: inner}
		s.fail.Store(true)
		ix := NewIndexer(s, (&latestFn{n: 12}).get, Options{PageSize: 2, SweepInterval: 5 * time.Second}, testLogger(t))
		clock := newTestClock()
		ix.now = clock.Now
		startRun(t, ix)

		ix.Nudge()
		for i, wait := range []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second, time.Minute, time.Minute} {
			retryAfter(t, ix, clock, s.failures.Load, int32(i+1), wait)
		}
	})

	t.Run("a tick after the retry time steps", func(t *testing.T) {
		inner, _ := linkedChain(t, 7, 12)
		s := &failingStore{fakeStore: inner}
		s.fail.Store(true)
		ix := NewIndexer(s, (&latestFn{n: 12}).get, Options{PageSize: 2, SweepInterval: 5 * time.Millisecond}, testLogger(t))
		clock := newTestClock()
		ix.now = clock.Now
		startRun(t, ix)

		require.Eventually(t, func() bool { return s.failures.Load() >= 1 }, 5*time.Second, time.Millisecond)
		time.Sleep(50 * time.Millisecond) // about ten ticks while the clock stands still
		require.Equal(t, int32(1), s.failures.Load(), "ticks before the retry time do not step")

		clock.Add(5 * time.Millisecond)
		require.Eventually(t, func() bool { return s.failures.Load() == 2 }, 5*time.Second, time.Millisecond, "the first tick after the retry time steps")
	})

	t.Run("a successful step clears the backoff", func(t *testing.T) {
		inner, want := linkedChain(t, 7, 12)
		s := &failingStore{fakeStore: inner}
		s.fail.Store(true)
		latest := &latestFn{n: 12}
		ix := NewIndexer(s, latest.get, Options{PageSize: 2, SweepInterval: 5 * time.Second}, testLogger(t))
		clock := newTestClock()
		ix.now = clock.Now
		startRun(t, ix)

		ix.Nudge()
		retryAfter(t, ix, clock, s.failures.Load, 1, 5*time.Second)
		retryAfter(t, ix, clock, s.failures.Load, 2, 10*time.Second)
		requireFailures(t, ix, s.failures.Load, 3, "the third attempt failed")

		s.fail.Store(false)
		clock.Add(20 * time.Second)
		ix.Nudge()
		require.Eventually(t, counterThrough(inner, 12), 5*time.Second, time.Millisecond)
		requireCounter(t, inner, 12, hash(12), want)

		// No backoff after a success: a nudge steps at once.
		want += appendLinked(t, inner, 13, 14)
		latest.set(14)
		ix.Nudge()
		require.Eventually(t, counterThrough(inner, 14), 5*time.Second, time.Millisecond, "a nudge after a success steps without waiting")
		requireCounter(t, inner, 14, hash(14), want)

		// The next failure waits the sweep interval again, not 40 s.
		s.fail.Store(true)
		ix.Nudge()
		retryAfter(t, ix, clock, s.failures.Load, 4, 5*time.Second)
	})
}

func TestRun_PageLimitHalvesOnFailureAndDoublesOnSuccess(t *testing.T) {
	inner, want := linkedChain(t, 7, 60)
	s := &countFailingStore{fakeStore: inner}
	s.fail.Store(true)
	ix := NewIndexer(s, (&latestFn{n: 60}).get, Options{PageSize: 8, SweepInterval: 5 * time.Second}, testLogger(t))
	clock := newTestClock()
	ix.now = clock.Now
	startRun(t, ix)

	ix.Nudge()
	for i, wait := range []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second} {
		retryAfter(t, ix, clock, s.failures.Load, int32(i+1), wait)
	}
	requireFailures(t, ix, s.failures.Load, 5, "the fifth attempt failed")
	inner.mu.Lock()
	require.Equal(t, []int{8, 4, 2, 1, 1}, inner.linkLimits, "each failed step halves the next page, down to one block")
	inner.mu.Unlock()

	s.fail.Store(false)
	clock.Add(time.Minute)
	ix.Nudge()
	require.Eventually(t, counterThrough(inner, 60), 5*time.Second, time.Millisecond)
	requireCounter(t, inner, 60, hash(60), want)
	inner.mu.Lock()
	defer inner.mu.Unlock()
	// 7 | 8-9 | 10-13 | 14-21 | 22-29 | 30-37 | 38-45 | 46-53 | 54-60
	require.Equal(t, []int{8, 4, 2, 1, 1, 1, 2, 4, 8, 8, 8, 8, 8, 8}, inner.linkLimits,
		"each successful step doubles the page, up to PageSize")
}

// blockingStore blocks Get until its context is done.
type blockingStore struct {
	*fakeStore
	once    sync.Once
	entered chan struct{}
}

func (s *blockingStore) Get(ctx context.Context) (*Counter, error) {
	s.once.Do(func() { close(s.entered) })
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestRun_CancelMidStepLogsNothing(t *testing.T) {
	inner, _ := linkedChain(t, 7, 8)
	s := &blockingStore{fakeStore: inner, entered: make(chan struct{})}
	h := &recordingHandler{}
	ix := NewIndexer(s, (&latestFn{n: 8}).get, Options{SweepInterval: time.Hour}, &logger.Logger{Logger: slog.New(h)})
	stop := startRun(t, ix)

	ix.Nudge()
	select {
	case <-s.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not step after a nudge")
	}
	stop()
	require.Empty(t, h.warnings(), "a step cut short by shutdown is not an error")
}

func TestStall_PersistingLogsErrorWithBothHashes(t *testing.T) {
	ctx := context.Background()
	s := newFakeStore(link(t, 7, nil, h0), link(t, 8, h0, h1), link(t, 11, h2, h3))
	h := &recordingHandler{}
	ix := NewIndexer(s, (&latestFn{n: 11}).get, Options{PageSize: 100}, &logger.Logger{Logger: slog.New(h)})
	clock := newTestClock()
	ix.now = clock.Now

	step := func() {
		t.Helper()
		_, err := ix.Step(ctx)
		require.NoError(t, err)
	}

	step()
	require.Len(t, h.atLevel(slog.LevelWarn), 1, "a warning when the walk first stops")
	require.Empty(t, h.atLevel(slog.LevelError))

	clock.Add(30 * time.Second)
	step()
	require.Len(t, h.atLevel(slog.LevelWarn), 1)
	require.Empty(t, h.atLevel(slog.LevelError), "not an error before a minute")

	clock.Add(31 * time.Second)
	step()
	errs := h.atLevel(slog.LevelError)
	require.Len(t, errs, 1, "an error once the stall has lasted a minute")
	require.Equal(t, "11", attr(errs[0], "block"))
	require.Equal(t, hex.EncodeToString(h2), attr(errs[0], "certificatePreviousHash"), "the stalled block's certificate previous hash")
	require.Equal(t, hex.EncodeToString(h1), attr(errs[0], "countedBlockHash"), "the last counted block's certificate hash")

	clock.Add(30 * time.Second)
	step()
	require.Len(t, h.atLevel(slog.LevelError), 1, "at most once a minute")

	clock.Add(30 * time.Second)
	step()
	require.Len(t, h.atLevel(slog.LevelError), 2, "again while the stall persists")
	require.Len(t, h.atLevel(slog.LevelWarn), 1)
}
