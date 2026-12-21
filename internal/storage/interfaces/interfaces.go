package interfaces

import (
	"context"
	"errors"

	"github.com/unicitynetwork/bft-go-base/types"

	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// ErrDuplicateKey is returned when a storage operation fails due to a duplicate key.
var ErrDuplicateKey = errors.New("duplicate key error")

// ErrStoreInFlight is returned by a certification request queue whose Store failed on the caller's side (the
// context ended) after the request was handed to the asynchronous writer, which may still queue it.
var ErrStoreInFlight = errors.New("store may still complete")

// CommitmentQueue handles commitment queue operations
type CommitmentQueue interface {
	// Store stores a new certification request
	Store(ctx context.Context, certificationRequest *models.CertificationRequest) error

	// GetByStateID retrieves a certification request by state ID
	GetByStateID(ctx context.Context, stateID api.StateID) (*models.CertificationRequest, error)

	// GetUnprocessedBatch retrieves a batch of unprocessed certification requests
	GetUnprocessedBatch(ctx context.Context, limit int) ([]*models.CertificationRequest, error)

	// GetUnprocessedBatchWithCursor retrieves a batch with cursor-based pagination
	GetUnprocessedBatchWithCursor(ctx context.Context, lastID string, limit int) ([]*models.CertificationRequest, string, error)

	// StreamCertificationRequests continuously streams certification requests to the provided channel
	StreamCertificationRequests(ctx context.Context, certificationRequestChannel chan<- *models.CertificationRequest) error

	// MarkProcessed acknowledges requests whose state has a finalized record.
	MarkProcessed(ctx context.Context, entries []CertificationRequestAck) error

	// Discard removes terminally rejected or expired queue entries by queue identity.
	// It returns the deliveries it retired, including partial progress on error.
	Discard(ctx context.Context, requests []*models.CertificationRequest) ([]*models.CertificationRequest, error)

	// Delete removes processed certification requests
	Delete(ctx context.Context, stateIDs []api.StateID) error

	// Count returns the total number of certification requests
	Count(ctx context.Context) (int64, error)

	// CountUnprocessed returns the number of unprocessed certification requests
	CountUnprocessed(ctx context.Context) (int64, error)

	// GetAllPending retrieves all pending (unacknowledged) certification requests.
	// Used to cleanup already-processed pending certification requests on startup.
	GetAllPending(ctx context.Context) ([]*models.CertificationRequest, error)

	// GetByStateIDs retrieves certification requests matching the given state IDs.
	// Streams through data in batches to avoid loading everything into memory.
	GetByStateIDs(ctx context.Context, stateIDs []api.StateID) (map[string]*models.CertificationRequest, error)

	// Lifecycle methods
	Initialize(ctx context.Context) error
	Close(ctx context.Context) error
}

// CertificationRequestAck represents the metadata required to acknowledge a certification request.
type CertificationRequestAck struct {
	StateID  api.StateID
	StreamID string
}

// AggregatorRecordStorage handles finalized aggregator records
type AggregatorRecordStorage interface {
	// Store stores a new aggregator record
	Store(ctx context.Context, record *models.AggregatorRecord) error

	// StoreBatch stores multiple aggregator records
	StoreBatch(ctx context.Context, records []*models.AggregatorRecord) error

	// GetByStateID retrieves an aggregator record by state ID
	GetByStateID(ctx context.Context, stateID api.StateID) (*models.AggregatorRecord, error)

	// GetByBlockNumber retrieves all records for a specific block
	GetByBlockNumber(ctx context.Context, blockNumber *api.BigInt) ([]*models.AggregatorRecord, error)

	// Count returns the total number of records
	Count(ctx context.Context) (int64, error)

	// EstimatedCount returns an approximate record count from collection metadata (O(1)).
	EstimatedCount(ctx context.Context) (int64, error)

	// GetExistingStateIDs returns which of the given state IDs already exist.
	GetExistingStateIDs(ctx context.Context, stateIDs []string) (map[string]bool, error)
}

// BlockStorage handles blockchain block storage
type BlockStorage interface {
	// Store stores a new block
	Store(ctx context.Context, block *models.Block) error

	// GetByNumber retrieves a block by number
	GetByNumber(ctx context.Context, blockNumber *api.BigInt) (*models.Block, error)

	// GetLatest retrieves the latest finalized block
	GetLatest(ctx context.Context) (*models.Block, error)

	// GetLatestNumber retrieves the latest finalized block number
	GetLatestNumber(ctx context.Context) (*api.BigInt, error)

	// GetLatestByRootHash retrieves the latest block with the given root hash
	GetLatestByRootHash(ctx context.Context, rootHash api.HexBytes) (*models.Block, error)

	// Count returns the total number of blocks
	Count(ctx context.Context) (int64, error)

	// GetFinalizedPage retrieves finalized blocks after afterBlock, through toBlock, in ascending order.
	GetFinalizedPage(ctx context.Context, afterBlock, toBlock *api.BigInt, limit int) ([]*models.Block, error)

	// GetNextFinalizedAfter retrieves the first finalized block after afterBlock, up to toBlock.
	GetNextFinalizedAfter(ctx context.Context, afterBlock, toBlock *api.BigInt) (*models.Block, error)

	// SetFinalized marks a block as finalized or unfinalized
	SetFinalized(ctx context.Context, blockNumber *api.BigInt, finalized bool) error

	// GetUnfinalized returns all unfinalized blocks (should be at most 1)
	GetUnfinalized(ctx context.Context) ([]*models.Block, error)
}

// SmtStorage handles Sparse Merkle Tree node storage
type SmtStorage interface {
	// Store stores a new SMT node
	Store(ctx context.Context, node *models.SmtNode) error

	// StoreBatch stores multiple SMT nodes
	StoreBatch(ctx context.Context, nodes []*models.SmtNode) error

	// UpsertBatch stores or updates multiple SMT nodes, replacing existing values
	UpsertBatch(ctx context.Context, nodes []*models.SmtNode) error

	// GetByKey retrieves an SMT node by key
	GetByKey(ctx context.Context, key api.HexBytes) (*models.SmtNode, error)

	// GetByKeys retrieves multiple SMT nodes by their keys
	GetByKeys(ctx context.Context, keys []api.HexBytes) ([]*models.SmtNode, error)

	// Delete removes an SMT node
	Delete(ctx context.Context, key api.HexBytes) error

	// DeleteBatch removes multiple SMT nodes
	DeleteBatch(ctx context.Context, keys []api.HexBytes) error

	// Count returns the total number of nodes
	Count(ctx context.Context) (int64, error)

	// EstimatedCount returns an approximate number of nodes using storage metadata.
	EstimatedCount(ctx context.Context) (int64, error)

	// GetAll retrieves all SMT nodes (use with caution)
	GetAll(ctx context.Context) ([]*models.SmtNode, error)

	// GetChunked retrieves SMT nodes in chunks for efficient loading
	GetChunked(ctx context.Context, offset, limit int) ([]*models.SmtNode, error)

	// GetExistingKeys returns which of the given keys already exist in the database
	GetExistingKeys(ctx context.Context, keys []string) (map[string]bool, error)
}

// LeadershipStorage handles high availability leadership state
type LeadershipStorage interface {
	// TryAcquireLock attempts to acquire the leadership lock,
	// returns true if the lock was successfully acquired,
	// returns false if the lock is already granted for this server.
	TryAcquireLock(ctx context.Context, lockID string, serverID string) (bool, error)

	// ReleaseLock releases the leadership lock, returns true if the lock was released, false otherwise.
	ReleaseLock(ctx context.Context, lockID string, serverID string) (bool, error)

	// UpdateHeartbeat updates the heartbeat timestamp to maintain leadership,
	// returns true if the lock document was successfully updated, false otherwise.
	UpdateHeartbeat(ctx context.Context, lockID string, serverID string) (bool, error)

	// IsLeader checks if the given server is the current leader.
	IsLeader(ctx context.Context, lockID string, serverID string) (bool, error)
}

var ErrTrustBaseNotFound = errors.New("trust base not found")
var ErrTrustBaseAlreadyExists = errors.New("trust base already exists")

type TrustBaseStorage interface {
	Store(ctx context.Context, trustBase types.RootTrustBase) error
	GetByEpoch(ctx context.Context, epoch uint64) (*types.RootTrustBaseV1, error)
	GetLatest(ctx context.Context) (*types.RootTrustBaseV1, error)
	GetTrustBases(ctx context.Context, from, to uint64) ([]*types.RootTrustBaseV1, error)
}

type TrustBaseProvider interface {
	GetByEpoch(ctx context.Context, epoch uint64) (*types.RootTrustBaseV1, error)
}

// Storage handles persistent data storage
type Storage interface {
	AggregatorRecordStorage() AggregatorRecordStorage
	BlockStorage() BlockStorage
	SmtStorage() SmtStorage
	LeadershipStorage() LeadershipStorage
	TrustBaseStorage() TrustBaseStorage

	Initialize(ctx context.Context) error
	Ping(ctx context.Context) error
	Close(ctx context.Context) error

	// Transaction support
	WithTransaction(ctx context.Context, fn func(context.Context) error) error
}
