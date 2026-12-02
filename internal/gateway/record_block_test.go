package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// recordBlockService names the block whose records include a state.
type recordBlockService struct {
	statusV2Service
	block *api.BigInt
	err   error

	mu    sync.Mutex
	asked []string
}

func (s *recordBlockService) RecordBlockNumber(_ context.Context, stateID api.StateID) (*api.BigInt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.asked = append(s.asked, stateID.String())
	return s.block, s.err
}

func (s *recordBlockService) lookups() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.asked...)
}

func newRecordBlockService(resp *api.GetInclusionProofResponseV2, hint api.ProofStatus) *recordBlockService {
	return &recordBlockService{
		statusV2Service: statusV2Service{fixedV2Service: fixedV2Service{resp: resp}, hint: hint},
		block:           api.NewBigIntFromUint64(9073358),
	}
}

func defaultProofHex(t *testing.T, golden string) string {
	t.Helper()
	var def string
	require.NoError(t, json.Unmarshal(decodeResult(t, golden), &def))
	return def
}

func TestV2StatusNamesTheRecordBlockOfAnIncludedState(t *testing.T) {
	svc := newRecordBlockService(v2Fixture(), api.ProofStatusPending)
	rpc := newRPCTestServer(t, svc, nil)
	_, body := postRPC(t, rpc, rpcBody(7, `{"stateId":"`+stateIDHex+`","includeStatus":true}`))

	def := defaultProofHex(t, goldenV2Success)
	require.Equal(t, `{"proof":"`+def+`","status":"included","recordBlockNumber":"9073358"}`, string(decodeResult(t, body)))
	require.Len(t, svc.lookups(), 1)
	require.Equal(t, stateIDHex, svc.lookups()[0][len(svc.lookups()[0])-64:], "looked up by the requested state ID")
}

// The default result stays the bare hex string, and costs no lookup.
func TestV2RecordBlockLeavesTheDefaultResultUnchanged(t *testing.T) {
	svc := newRecordBlockService(v2Fixture(), api.ProofStatusUnknown)
	rpc := newRPCTestServer(t, svc, nil)
	_, body := postRPC(t, rpc, rpcBody(7, `{"stateId":"`+stateIDHex+`"}`))
	require.Equal(t, goldenV2Success, body)
	require.Empty(t, svc.lookups())
}

// A state that is not included has no record block, and is not looked up.
func TestV2RecordBlockIsAbsentForAStateNotIncluded(t *testing.T) {
	svc := newRecordBlockService(emptyV2Fixture(), api.ProofStatusPending)
	rpc := newRPCTestServer(t, svc, nil)
	_, body := postRPC(t, rpc, rpcBody(7, `{"stateId":"`+stateIDHex+`","includeStatus":true}`))

	def := defaultProofHex(t, goldenV2Empty)
	require.Equal(t, `{"proof":"`+def+`","status":"pending"}`, string(decodeResult(t, body)))
	require.Empty(t, svc.lookups())
}

// The block number is a hint beside a valid proof: a failed or empty lookup leaves it out
// and never turns the answer into an error.
func TestV2RecordBlockLookupMissOrFailureLeavesItOut(t *testing.T) {
	def := defaultProofHex(t, goldenV2Success)
	for name, svc := range map[string]*recordBlockService{
		"lookup error": func() *recordBlockService {
			s := newRecordBlockService(v2Fixture(), api.ProofStatusUnknown)
			s.err = errors.New("database unavailable")
			return s
		}(),
		"no record": func() *recordBlockService {
			s := newRecordBlockService(v2Fixture(), api.ProofStatusUnknown)
			s.block = nil
			return s
		}(),
	} {
		rpc := newRPCTestServer(t, svc, nil)
		_, body := postRPC(t, rpc, rpcBody(7, `{"stateId":"`+stateIDHex+`","includeStatus":true}`))
		require.Equal(t, `{"proof":"`+def+`","status":"included"}`, string(decodeResult(t, body)), name)
		require.Len(t, svc.lookups(), 1, name)
	}
}

// A service that cannot name the block answers exactly as before.
func TestV2RecordBlockWithoutProviderKeepsTheObject(t *testing.T) {
	rpc := newRPCTestServer(t, &statusV2Service{fixedV2Service: fixedV2Service{resp: v2Fixture()}}, nil)
	_, body := postRPC(t, rpc, rpcBody(7, `{"stateId":"`+stateIDHex+`","includeStatus":true}`))
	def := defaultProofHex(t, goldenV2Success)
	require.Equal(t, `{"proof":"`+def+`","status":"included"}`, string(decodeResult(t, body)))
}

// waitedRecordBlockService is a waitService that also names the record block.
type waitedRecordBlockService struct {
	waitService
	mu    sync.Mutex
	asked int
}

func (s *waitedRecordBlockService) RecordBlockNumber(context.Context, api.StateID) (*api.BigInt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.asked++
	return api.NewBigIntFromUint64(9073358), nil
}

func (s *waitedRecordBlockService) lookups() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.asked
}

func TestV2WaitedNamesTheRecordBlockOfAnIncludedState(t *testing.T) {
	sid := `"stateId":"` + stateIDHex + `"`
	svc := &waitedRecordBlockService{}
	svc.included.Store(true)
	svc.hint.Store(api.ProofStatusPending)
	_, _, post := lpServer(t, svc, 8, 8)
	def := defaultProofHex(t, goldenV2Success)

	require.Equal(t, `{"proof":"`+def+`","waitedMs":0,"recordBlockNumber":"9073358"}`,
		string(decodeResult(t, post(v2req(7, `{`+sid+`,"waitMs":2000}`)))))
	require.Equal(t, `{"proof":"`+def+`","status":"included","waitedMs":0,"recordBlockNumber":"9073358"}`,
		string(decodeResult(t, post(v2req(7, `{`+sid+`,"waitMs":2000,"includeStatus":true}`)))))
	require.Equal(t, 2, svc.lookups(), "one lookup per answer, not per read")
}

func TestV2WaitedRecordBlockIsAbsentForAStateNotIncluded(t *testing.T) {
	sid := `"stateId":"` + stateIDHex + `"`
	svc := &waitedRecordBlockService{}
	svc.hint.Store(api.ProofStatusUnknown)
	_, _, post := lpServer(t, svc, 8, 8)
	def := defaultProofHex(t, goldenV2Empty)

	require.Equal(t, `{"proof":"`+def+`","status":"unknown","waitedMs":0}`,
		string(decodeResult(t, post(v2req(7, `{`+sid+`,"waitMs":2000,"includeStatus":true}`)))))
	require.Zero(t, svc.lookups())
}

// blockingRecordBlockService never answers the lookup before its context ends.
type blockingRecordBlockService struct {
	statusV2Service
}

func (s *blockingRecordBlockService) RecordBlockNumber(ctx context.Context, _ api.StateID) (*api.BigInt, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// A hung lookup costs a bounded delay and leaves the field out: it never holds a valid proof
// until the method timeout.
func TestV2RecordBlockLookupIsBounded(t *testing.T) {
	prev := recordBlockLookupTimeout
	recordBlockLookupTimeout = 50 * time.Millisecond
	t.Cleanup(func() { recordBlockLookupTimeout = prev })

	svc := &blockingRecordBlockService{statusV2Service{fixedV2Service: fixedV2Service{resp: v2Fixture()}}}
	rpc := newRPCTestServer(t, svc, nil)
	start := time.Now()
	_, body := postRPC(t, rpc, rpcBody(7, `{"stateId":"`+stateIDHex+`","includeStatus":true}`))
	require.Less(t, time.Since(start), 2*time.Second)
	def := defaultProofHex(t, goldenV2Success)
	require.Equal(t, `{"proof":"`+def+`","status":"included"}`, string(decodeResult(t, body)))
}
