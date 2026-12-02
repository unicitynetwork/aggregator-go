package service

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/unicitynetwork/aggregator-go/internal/gateway"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// The gateway finds the method by an interface check, so a signature drift would silently drop
// the field from every answer.
var _ gateway.RecordBlockProvider = (*AggregatorService)(nil)

type failingRecordStorage struct {
	testAggregatorRecordStorage
	err error
}

func (s *failingRecordStorage) GetByStateID(context.Context, api.StateID) (*models.AggregatorRecord, error) {
	return nil, s.err
}

func TestRecordBlockNumberNamesTheBlockOfTheFinalizedRecord(t *testing.T) {
	req := createTestCertificationRequests(t, 1)[0]
	other := createTestCertificationRequests(t, 2)[1]
	records := &testAggregatorRecordStorage{byStateID: map[string]*models.AggregatorRecord{
		req.StateID.String(): {Version: 2, StateID: req.StateID, BlockNumber: api.NewBigIntFromUint64(9073358)},
	}}
	service := &AggregatorService{storage: &testStorage{recordStorage: records}}

	block, err := service.RecordBlockNumber(context.Background(), req.StateID)
	require.NoError(t, err)
	require.NotNil(t, block)
	require.Equal(t, "9073358", block.String())

	block, err = service.RecordBlockNumber(context.Background(), other.StateID)
	require.NoError(t, err)
	require.Nil(t, block, "no finalized record: no block")
	require.Equal(t, 2, records.getByStateIDCalls)
}

func TestRecordBlockNumberReportsAStorageError(t *testing.T) {
	req := createTestCertificationRequests(t, 1)[0]
	service := &AggregatorService{storage: &testStorage{
		recordStorage: &failingRecordStorage{err: errors.New("database unavailable")},
	}}

	block, err := service.RecordBlockNumber(context.Background(), req.StateID)
	require.ErrorContains(t, err, "database unavailable")
	require.Nil(t, block)
}
