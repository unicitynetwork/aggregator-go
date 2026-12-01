package service

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/unicitynetwork/aggregator-go/internal/commitmentcount"
	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

type heightBlockStorage struct {
	*testBlockStorage
	latest *api.BigInt
}

// GetLatestNumber fails on an ended context, as the MongoDB store does.
func (s *heightBlockStorage) GetLatestNumber(ctx context.Context) (*api.BigInt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.latest, nil
}

type stubCountReader struct {
	counter *commitmentcount.Counter
	err     error
	calls   atomic.Int64
}

func (r *stubCountReader) Get(context.Context) (*commitmentcount.Counter, error) {
	r.calls.Add(1)
	return r.counter, r.err
}

// blockingCountReader blocks until its context ends, like a counter read
// stuck on a slow database.
type blockingCountReader struct{}

func (blockingCountReader) Get(ctx context.Context) (*commitmentcount.Counter, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func newHeightService(t *testing.T, height uint64) *AggregatorService {
	t.Helper()
	log, err := logger.New("error", "text", "stdout", false)
	require.NoError(t, err)
	return &AggregatorService{
		logger: log,
		storage: &testStorage{blockStorage: &heightBlockStorage{
			testBlockStorage: &testBlockStorage{},
			latest:           api.NewBigIntFromUint64(height),
		}},
	}
}

func TestGetBlockHeight_Commitments(t *testing.T) {
	svc := newHeightService(t, 12)
	svc.SetCommitmentCountReader(&stubCountReader{counter: &commitmentcount.Counter{
		CountedThroughBlock: api.NewBigIntFromUint64(11),
		RootHash:            []byte{1},
		Count:               5,
	}})

	resp, err := svc.GetBlockHeight(context.Background())
	require.NoError(t, err)
	require.Equal(t, "12", resp.BlockNumber.String())
	require.NotNil(t, resp.Commitments)
	require.Equal(t, "5", resp.Commitments.Count.String())
	require.Equal(t, "11", resp.Commitments.CountedThroughBlock.String())
}

func TestGetBlockHeight_NoReaderOrNoCounter(t *testing.T) {
	svc := newHeightService(t, 12)
	resp, err := svc.GetBlockHeight(context.Background())
	require.NoError(t, err)
	require.Equal(t, "12", resp.BlockNumber.String())
	require.Nil(t, resp.Commitments)

	svc.SetCommitmentCountReader(&stubCountReader{})
	resp, err = svc.GetBlockHeight(context.Background())
	require.NoError(t, err)
	require.Equal(t, "12", resp.BlockNumber.String())
	require.Nil(t, resp.Commitments)
}

func TestGetBlockHeight_ReaderErrorKeepsHeight(t *testing.T) {
	svc := newHeightService(t, 12)
	reader := &stubCountReader{err: errors.New("mongo down")}
	svc.SetCommitmentCountReader(reader)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := svc.GetBlockHeight(context.Background())
			require.NoError(t, err)
			require.Equal(t, "12", resp.BlockNumber.String())
			require.Nil(t, resp.Commitments)
		}()
	}
	wg.Wait()
	require.Equal(t, int64(8), reader.calls.Load())
}

func TestGetBlockHeight_CounterWithoutBlockOmitsCommitments(t *testing.T) {
	svc := newHeightService(t, 12)
	svc.SetCommitmentCountReader(&stubCountReader{counter: &commitmentcount.Counter{Count: 5}})

	resp, err := svc.GetBlockHeight(context.Background())
	require.NoError(t, err)
	require.Equal(t, "12", resp.BlockNumber.String())
	require.Nil(t, resp.Commitments)
}

// warnRecorder collects the messages and attributes of warnings.
type warnRecorder struct {
	mu    sync.Mutex
	warns []string
}

func (h *warnRecorder) Enabled(context.Context, slog.Level) bool { return true }
func (h *warnRecorder) Handle(_ context.Context, r slog.Record) error {
	if r.Level < slog.LevelWarn {
		return nil
	}
	msg := r.Message
	r.Attrs(func(a slog.Attr) bool {
		msg += " " + a.Key + "=" + a.Value.String()
		return true
	})
	h.mu.Lock()
	defer h.mu.Unlock()
	h.warns = append(h.warns, msg)
	return nil
}
func (h *warnRecorder) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *warnRecorder) WithGroup(string) slog.Handler      { return h }

func (h *warnRecorder) all() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.warns...)
}

// A counter ahead of the height is left over from another chain (a reset
// that kept commitment_count): its count is not this chain's.
func TestGetBlockHeight_CounterAheadOfHeightOmitsCommitments(t *testing.T) {
	svc := newHeightService(t, 12)
	h := &warnRecorder{}
	svc.logger = &logger.Logger{Logger: slog.New(h)}
	reader := &stubCountReader{counter: &commitmentcount.Counter{
		CountedThroughBlock: api.NewBigIntFromUint64(13),
		RootHash:            []byte{1},
		Count:               5,
	}}
	svc.SetCommitmentCountReader(reader)

	for i := 0; i < 2; i++ {
		resp, err := svc.GetBlockHeight(context.Background())
		require.NoError(t, err)
		require.Equal(t, "12", resp.BlockNumber.String())
		require.Nil(t, resp.Commitments)
	}
	warns := h.all()
	require.Len(t, warns, 1, "warned once, rate limited")
	require.Contains(t, warns[0], "ahead")
	require.Contains(t, warns[0], "countedThroughBlock=13")
	require.Contains(t, warns[0], "blockNumber=12")

	// A counter at the height is reported.
	reader.counter.CountedThroughBlock = api.NewBigIntFromUint64(12)
	resp, err := svc.GetBlockHeight(context.Background())
	require.NoError(t, err)
	require.NotNil(t, resp.Commitments)
	require.Equal(t, "12", resp.Commitments.CountedThroughBlock.String())
}

// orderedHeightStorage logs each height read into a shared call log.
type orderedHeightStorage struct {
	*testBlockStorage
	latest *api.BigInt
	log    *[]string
}

func (s *orderedHeightStorage) GetLatestNumber(context.Context) (*api.BigInt, error) {
	*s.log = append(*s.log, "height")
	return s.latest, nil
}

// orderedCountReader logs each counter read into the same call log.
type orderedCountReader struct {
	counter *commitmentcount.Counter
	log     *[]string
}

func (r *orderedCountReader) Get(context.Context) (*commitmentcount.Counter, error) {
	*r.log = append(*r.log, "counter")
	return r.counter, nil
}

// The counter is read before the height: the height only grows and the
// counter only advances to finalized blocks, so countedThroughBlock never
// passes blockNumber in one answer unless the counter is from another chain.
func TestGetBlockHeight_ReadsCounterBeforeHeight(t *testing.T) {
	var calls []string
	svc := newHeightService(t, 12)
	svc.storage = &testStorage{blockStorage: &orderedHeightStorage{
		testBlockStorage: &testBlockStorage{},
		latest:           api.NewBigIntFromUint64(12),
		log:              &calls,
	}}
	svc.SetCommitmentCountReader(&orderedCountReader{
		counter: &commitmentcount.Counter{CountedThroughBlock: api.NewBigIntFromUint64(12), Count: 5},
		log:     &calls,
	})

	resp, err := svc.GetBlockHeight(context.Background())
	require.NoError(t, err)
	require.NotNil(t, resp.Commitments)
	require.Equal(t, []string{"counter", "height"}, calls)
}

func TestGetBlockHeight_SlowCounterReadLeavesTimeForHeight(t *testing.T) {
	defer func(d time.Duration) { commitmentCountReadTimeout = d }(commitmentCountReadTimeout)
	commitmentCountReadTimeout = 20 * time.Millisecond

	svc := newHeightService(t, 12)
	svc.SetCommitmentCountReader(blockingCountReader{})

	// The method's own budget, far longer than the counter read's bound.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	resp, err := svc.GetBlockHeight(ctx)
	require.NoError(t, err, "a slow counter read must not use up the height's time")
	require.Equal(t, "12", resp.BlockNumber.String())
	require.Nil(t, resp.Commitments)
}
