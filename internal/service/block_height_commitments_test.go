package service

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/unicitynetwork/aggregator-go/internal/commitmentcount"
	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

type heightBlockStorage struct {
	*testBlockStorage
	latest *api.BigInt
}

func (s *heightBlockStorage) GetLatestNumber(context.Context) (*api.BigInt, error) {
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
