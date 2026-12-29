package mongodb

import (
	"context"
	"errors"
	"fmt"
	"math/big"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/storage/interfaces"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

const blockCollection = "blocks"

func finalizingBlockFilter() bson.M {
	return bson.M{"$or": []bson.M{
		{"status": bson.M{"$exists": false}},
		{"status": ""},
		{"status": models.FinalityStatusFinalizing},
	}}
}

// BlockStorage implements block storage for MongoDB
type BlockStorage struct {
	collection *mongo.Collection
}

// NewBlockStorage creates a new block storage instance
func NewBlockStorage(db *mongo.Database) *BlockStorage {
	return &BlockStorage{
		collection: db.Collection(blockCollection),
	}
}

// bigIntToDecimal128 converts a BigInt to Decimal128 for MongoDB queries
func bigIntToDecimal128(bigInt *api.BigInt) primitive.Decimal128 {
	decimal, err := primitive.ParseDecimal128(bigInt.String())
	if err != nil {
		// Fallback to zero if parsing fails (should never happen with valid BigInt)
		return primitive.NewDecimal128(0, 0)
	}
	return decimal
}

// Store stores a new block
func (bs *BlockStorage) Store(ctx context.Context, block *models.Block) error {
	blockBSON, err := block.ToBSON()
	if err != nil {
		return fmt.Errorf("failed to convert block to bson: %w", err)
	}
	if block.Status == models.FinalityStatusProposed && !block.Finalized {
		// The same round may be rebuilt after its uncertified proposal was
		// abandoned. A live or finalized row still conflicts on the unique index.
		filter := bson.M{"index": blockBSON.Index, "finalized": false, "status": models.FinalityStatusAbandoned}
		_, err = bs.collection.ReplaceOne(ctx, filter, blockBSON, options.Replace().SetUpsert(true))
	} else {
		_, err = bs.collection.InsertOne(ctx, blockBSON)
	}
	if err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return fmt.Errorf("block already exists: %w", interfaces.ErrDuplicateKey)
		}
		return fmt.Errorf("failed to store block: %w", err)
	}
	return nil
}

// StoreParentProposal stores the proposal of a parent round. It takes the place of an earlier proposal
// of the round that can no longer be certified: an abandoned one, or one with an older reference time.
// A finalized block, or another proposal with the same or a newer reference time, is kept and reported
// as ErrDuplicateKey.
func (bs *BlockStorage) StoreParentProposal(ctx context.Context, block *models.Block) error {
	return bs.replaceUnfinalized(ctx, block, bson.M{"$or": bson.A{
		bson.M{"status": models.FinalityStatusAbandoned},
		bson.M{"referenceTime": bson.M{"$lt": block.ReferenceTime}},
		bson.M{"referenceTime": block.ReferenceTime, "rootHash": block.RootHash.String()},
	}})
}

// StoreFinalizedParentBlock stores a certified parent block in place of any proposal of its round. A
// finalized block is kept and reported as ErrDuplicateKey.
func (bs *BlockStorage) StoreFinalizedParentBlock(ctx context.Context, block *models.Block) error {
	return bs.replaceUnfinalized(ctx, block, bson.M{})
}

// replaceUnfinalized replaces the unfinalized row of the block number that matches filter, or inserts
// the block. The unique index on the number refuses the insert when the row does not match.
func (bs *BlockStorage) replaceUnfinalized(ctx context.Context, block *models.Block, filter bson.M) error {
	blockBSON, err := block.ToBSON()
	if err != nil {
		return fmt.Errorf("failed to convert block to bson: %w", err)
	}
	filter["index"] = blockBSON.Index
	filter["finalized"] = false
	if _, err := bs.collection.ReplaceOne(ctx, filter, blockBSON, options.Replace().SetUpsert(true)); err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return fmt.Errorf("block already exists: %w", interfaces.ErrDuplicateKey)
		}
		return fmt.Errorf("failed to store block: %w", err)
	}
	return nil
}

// GetByNumber retrieves a block by number
func (bs *BlockStorage) GetByNumber(ctx context.Context, blockNumber *api.BigInt) (*models.Block, error) {
	return bs.getByNumber(ctx, blockNumber, true)
}

// GetByNumberAnyFinalization retrieves a block regardless of its finality status.
func (bs *BlockStorage) GetByNumberAnyFinalization(ctx context.Context, blockNumber *api.BigInt) (*models.Block, error) {
	return bs.getByNumber(ctx, blockNumber, false)
}

func (bs *BlockStorage) getByNumber(ctx context.Context, blockNumber *api.BigInt, finalizedOnly bool) (*models.Block, error) {
	var blockBSON models.BlockBSON
	indexDecimal := bigIntToDecimal128(blockNumber)
	filter := bson.M{"index": indexDecimal}
	if finalizedOnly {
		filter["finalized"] = true
	}
	err := bs.collection.FindOne(ctx, filter).Decode(&blockBSON)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get block by number: %w", err)
	}

	block, err := blockBSON.FromBSON()
	if err != nil {
		return nil, fmt.Errorf("failed to convert from BSON: %w", err)
	}
	return block, nil
}

// GetLatest retrieves the latest finalized block
func (bs *BlockStorage) GetLatest(ctx context.Context) (*models.Block, error) {
	opts := options.FindOne().SetSort(bson.M{"index": -1})
	filter := bson.M{"finalized": true}

	var blockBSON models.BlockBSON
	err := bs.collection.FindOne(ctx, filter, opts).Decode(&blockBSON)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get latest block: %w", err)
	}

	block, err := blockBSON.FromBSON()
	if err != nil {
		return nil, fmt.Errorf("failed to convert from BSON: %w", err)
	}
	return block, nil
}

// GetLatestNumber retrieves the latest finalized block number
func (bs *BlockStorage) GetLatestNumber(ctx context.Context) (*api.BigInt, error) {
	opts := options.FindOne().
		SetProjection(bson.M{"index": 1}).
		SetSort(bson.M{"index": -1})
	filter := bson.M{"finalized": true}

	var result struct {
		Index primitive.Decimal128 `bson:"index"`
	}

	err := bs.collection.FindOne(ctx, filter, opts).Decode(&result)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get latest block number: %w", err)
	}

	blockNumber, err := api.NewBigIntFromString(result.Index.String())
	if err != nil {
		return nil, fmt.Errorf("failed to parse latest block number: %w", err)
	}

	return blockNumber, nil
}

// GetLatestByRootHash retrieves the latest finalized block with the given root hash
func (bs *BlockStorage) GetLatestByRootHash(ctx context.Context, rootHash api.HexBytes) (*models.Block, error) {
	filter := bson.M{"rootHash": rootHash.String(), "finalized": true}
	opts := options.FindOne().SetSort(bson.M{"index": -1})

	var blockBSON models.BlockBSON
	err := bs.collection.FindOne(ctx, filter, opts).Decode(&blockBSON)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get latest block by root hash: %w", err)
	}

	block, err := blockBSON.FromBSON()
	if err != nil {
		return nil, fmt.Errorf("failed to convert from BSON: %w", err)
	}
	return block, nil
}

// Count returns the total number of blocks
func (bs *BlockStorage) Count(ctx context.Context) (int64, error) {
	count, err := bs.collection.CountDocuments(ctx, bson.M{})
	if err != nil {
		return 0, fmt.Errorf("failed to count blocks: %w", err)
	}
	return count, nil
}

// GetFinalizedPage retrieves a bounded page of finalized blocks after afterBlock, up to toBlock.
func (bs *BlockStorage) GetFinalizedPage(ctx context.Context, afterBlock, toBlock *api.BigInt, limit int) ([]*models.Block, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("finalized block page limit must be positive")
	}

	afterDecimal := bigIntToDecimal128(afterBlock)
	toDecimal := bigIntToDecimal128(toBlock)
	filter := bson.M{
		"index": bson.M{
			"$gt":  afterDecimal,
			"$lte": toDecimal,
		},
		"finalized": true,
	}
	opts := options.Find().
		SetSort(bson.M{"index": 1}).
		SetLimit(int64(limit))
	cursor, err := bs.collection.Find(ctx, filter, opts)
	if err != nil {
		return nil, fmt.Errorf("failed to find finalized block page after %s: %w", afterBlock.String(), err)
	}
	defer cursor.Close(ctx)

	blocks := make([]*models.Block, 0, limit)
	for cursor.Next(ctx) {
		var blockBSON models.BlockBSON
		if err := cursor.Decode(&blockBSON); err != nil {
			return nil, fmt.Errorf("failed to decode finalized block page: %w", err)
		}
		block, err := blockBSON.FromBSON()
		if err != nil {
			return nil, fmt.Errorf("failed to convert finalized block page from BSON: %w", err)
		}
		blocks = append(blocks, block)
	}
	if err := cursor.Err(); err != nil {
		return nil, fmt.Errorf("finalized block page cursor error: %w", err)
	}
	return blocks, nil
}

// GetNextFinalizedAfter retrieves the first finalized block after afterBlock, up to toBlock.
func (bs *BlockStorage) GetNextFinalizedAfter(ctx context.Context, afterBlock, toBlock *api.BigInt) (*models.Block, error) {
	afterDecimal := bigIntToDecimal128(afterBlock)
	toDecimal := bigIntToDecimal128(toBlock)

	filter := bson.M{
		"index": bson.M{
			"$gt":  afterDecimal,
			"$lte": toDecimal,
		},
		"finalized": true,
	}
	opts := options.FindOne().SetSort(bson.M{"index": 1})

	var blockBSON models.BlockBSON
	err := bs.collection.FindOne(ctx, filter, opts).Decode(&blockBSON)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to find next finalized block after %s: %w", afterBlock.String(), err)
	}

	block, err := blockBSON.FromBSON()
	if err != nil {
		return nil, fmt.Errorf("failed to convert from BSON: %w", err)
	}
	return block, nil
}

// partitionViewIndexName names the partial index over the blocks which carry a partition view.
const partitionViewIndexName = "index_with_partition_view"

// PrunePartitionViews unsets the partition view of up to limit blocks whose number is below the
// given one, oldest first, and returns how many blocks it changed. Only the latest finalized block
// (and an in-flight finalizing candidate above it) needs its view, so the caller passes the number
// of a block which is durably finalized: the cutoff is a height, never "everything except my
// block", and a stale caller can only clear blocks which are older than the newest one anyway.
// The UC of a block is left as it is; a view is only ever cleared together with nothing else.
func (bs *BlockStorage) PrunePartitionViews(ctx context.Context, below *api.BigInt, limit int) (int, error) {
	if below == nil || limit <= 0 {
		return 0, errors.New("prune partition views: block number and a positive limit are required")
	}
	filter := bson.M{
		"index":         bson.M{"$lt": bigIntToDecimal128(below)},
		"partitionView": bson.M{"$exists": true},
	}
	cursor, err := bs.collection.Find(ctx, filter,
		options.Find().SetSort(bson.D{{Key: "index", Value: 1}}).SetLimit(int64(limit)).
			SetProjection(bson.M{"index": 1}))
	if err != nil {
		return 0, fmt.Errorf("failed to find blocks with partition views: %w", err)
	}
	var found []struct {
		Index bson.RawValue `bson:"index"`
	}
	if err := cursor.All(ctx, &found); err != nil {
		return 0, fmt.Errorf("failed to read blocks with partition views: %w", err)
	}
	if len(found) == 0 {
		return 0, nil
	}
	ids := make(bson.A, 0, len(found))
	for _, f := range found {
		ids = append(ids, f.Index)
	}
	// the cutoff is part of the update as well: nothing at or above it is ever touched
	filter["index"] = bson.M{"$lt": bigIntToDecimal128(below), "$in": ids}
	res, err := bs.collection.UpdateMany(ctx, filter, bson.M{"$unset": bson.M{"partitionView": ""}})
	if err != nil {
		return 0, fmt.Errorf("failed to unset partition views: %w", err)
	}
	return int(res.ModifiedCount), nil
}

// PruneRecentPartitionViews unsets, in one indexed update, the partition view of the blocks in
// [below-window, below): the heights right behind a durably finalized block, where the views left
// by earlier finalizations live. The cutoff is a height as in PrunePartitionViews. What lies
// further back (crash leftovers, history of earlier versions) is the startup sweep's job.
func (bs *BlockStorage) PruneRecentPartitionViews(ctx context.Context, below *api.BigInt, window int) (int, error) {
	if below == nil || window <= 0 {
		return 0, errors.New("prune partition views: block number and a positive window are required")
	}
	index := bson.M{"$lt": bigIntToDecimal128(below)}
	if low := new(big.Int).Sub(below.Int, big.NewInt(int64(window))); low.Sign() > 0 {
		index["$gte"] = bigIntToDecimal128(api.NewBigInt(low))
	}
	res, err := bs.collection.UpdateMany(ctx,
		bson.M{"index": index, "partitionView": bson.M{"$exists": true}},
		bson.M{"$unset": bson.M{"partitionView": ""}})
	if err != nil {
		return 0, fmt.Errorf("failed to unset partition views: %w", err)
	}
	return int(res.ModifiedCount), nil
}

// EnsurePartitionViewIndex creates the partial index over the blocks which carry a partition view if it does not
// exist. It is a performance index only (the pruning is correct without it, it just has to look at more documents)
// and building it scans the whole collection once, so it is not part of the fatal startup indexes: the storage
// builds it in the background (Storage.startPartitionViewIndexBuild). It shares the key pattern {index: 1} with the
// unique index_1, which MongoDB accepts from 5.0 on (the documented minimum).
func (bs *BlockStorage) EnsurePartitionViewIndex(ctx context.Context) error {
	_, err := bs.collection.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "index", Value: 1}},
		Options: options.Index().SetName(partitionViewIndexName).
			SetPartialFilterExpression(bson.M{"partitionView": bson.M{"$exists": true}}),
	})
	if err != nil {
		return fmt.Errorf("failed to create the partition view index: %w", err)
	}
	return nil
}

// CreateIndexes creates necessary indexes for the block collection
func (bs *BlockStorage) CreateIndexes(ctx context.Context) error {
	indexes := []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "index", Value: 1}},
			Options: options.Index().SetUnique(true),
		},
		{
			Keys: bson.D{{Key: "createdAt", Value: -1}},
		},
		{
			Keys: bson.D{{Key: "chainId", Value: 1}},
		},
		{
			Keys: bson.D{{Key: "rootHash", Value: 1}, {Key: "index", Value: -1}},
		},
		{
			Keys: bson.D{{Key: "finalized", Value: 1}, {Key: "index", Value: -1}},
		},
	}

	_, err := bs.collection.Indexes().CreateMany(ctx, indexes)
	if err != nil {
		return fmt.Errorf("failed to create block indexes: %w", err)
	}

	return nil
}

// SetFinalized marks a block as finalized or unfinalized
func (bs *BlockStorage) SetFinalized(ctx context.Context, blockNumber *api.BigInt, finalized bool) error {
	indexDecimal := bigIntToDecimal128(blockNumber)
	filter := bson.M{"index": indexDecimal}
	status := models.FinalityStatusFinalizing
	if finalized {
		status = models.FinalityStatusFinalized
	}
	update := bson.M{"$set": bson.M{"finalized": finalized, "status": status}}

	result, err := bs.collection.UpdateOne(ctx, filter, update)
	if err != nil {
		return fmt.Errorf("failed to set block finalized status: %w", err)
	}
	if result.MatchedCount == 0 {
		return fmt.Errorf("block %s not found", blockNumber.String())
	}
	return nil
}

func (bs *BlockStorage) SetStatus(ctx context.Context, blockNumber *api.BigInt, status string) error {
	filter := bson.M{"index": bigIntToDecimal128(blockNumber)}
	update := bson.M{"status": status, "finalized": status == models.FinalityStatusFinalized}
	result, err := bs.collection.UpdateOne(ctx, filter, bson.M{"$set": update})
	if err != nil {
		return fmt.Errorf("failed to set block status: %w", err)
	}
	if result.MatchedCount == 0 {
		return fmt.Errorf("block %s not found", blockNumber.String())
	}
	return nil
}

// SetFinalizingWithCertificate marks a certified block as finalizing and
// persists the UC before non-disk SMT node writes begin.
func (bs *BlockStorage) SetFinalizingWithCertificate(ctx context.Context, block *models.Block) error {
	return bs.setCertificate(ctx, block, models.FinalityStatusFinalizing)
}

// SetFinalizedWithCertificate marks a block finalized and persists the UC that
// may have arrived after the proposed block was first stored.
func (bs *BlockStorage) SetFinalizedWithCertificate(ctx context.Context, block *models.Block) error {
	return bs.setCertificate(ctx, block, models.FinalityStatusFinalized)
}

// Disk finalization can skip the finalizing marker, so both transitions must
// independently match the stored proposal and leave a finalized winner intact.
func (bs *BlockStorage) setCertificate(ctx context.Context, block *models.Block, status string) error {
	if block == nil {
		return errors.New("block is nil")
	}
	filter := bson.M{
		"index":      bigIntToDecimal128(block.Index),
		"rootHash":   block.RootHash.String(),
		"proposalId": block.ProposalID,
		"finalized":  false,
		"status":     bson.M{"$ne": models.FinalityStatusAbandoned},
	}
	if block.ProposalID == "" {
		filter["proposalId"] = bson.M{"$in": bson.A{"", nil}}
	}
	update := certificateUpdate(block, bson.M{
		"finalized": status == models.FinalityStatusFinalized,
		"status":    status,
	})

	result, err := bs.collection.UpdateOne(ctx, filter, update)
	if err != nil {
		return fmt.Errorf("failed to set block as %s with certificate: %w", status, err)
	}
	if result.MatchedCount != 0 {
		return nil
	}

	// Another writer may have finalized this proposal since the caller read
	// it. Preserve its certificate, view and finalized record visibility.
	filter["finalized"] = true
	err = bs.collection.FindOne(ctx, filter, options.FindOne().SetProjection(bson.M{"_id": 1})).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return fmt.Errorf("block %s missing or abandoned, or does not match the proposal", block.Index.String())
	}
	if err != nil {
		return fmt.Errorf("failed to check whether block %s is already finalized: %w", block.Index.String(), err)
	}
	return nil
}

// GetUnfinalized returns all unfinalized blocks (should be at most 1 in normal operation)
func (bs *BlockStorage) GetUnfinalized(ctx context.Context) ([]*models.Block, error) {
	filter := finalizingBlockFilter()
	filter["finalized"] = false
	opts := options.Find().SetSort(bson.M{"index": 1})

	cursor, err := bs.collection.Find(ctx, filter, opts)
	if err != nil {
		return nil, fmt.Errorf("failed to find unfinalized blocks: %w", err)
	}
	defer cursor.Close(ctx)

	var blocks []*models.Block
	for cursor.Next(ctx) {
		var blockBSON models.BlockBSON
		if err := cursor.Decode(&blockBSON); err != nil {
			return nil, fmt.Errorf("failed to decode block: %w", err)
		}

		block, err := blockBSON.FromBSON()
		if err != nil {
			return nil, fmt.Errorf("failed to convert from BSON: %w", err)
		}
		blocks = append(blocks, block)
	}

	if err := cursor.Err(); err != nil {
		return nil, fmt.Errorf("cursor error: %w", err)
	}

	return blocks, nil
}

// certificateUpdate builds the update which persists the block's UC together with its
// optional partition view. The view is always written or cleared in the same update as
// the UC, so a stored view can only belong to the stored UC bytes.
func certificateUpdate(block *models.Block, set bson.M) bson.M {
	set["unicityCertificate"] = block.UnicityCertificate.String()
	if fragment := block.ParentFragment; fragment != nil {
		// A child block holds one parent proof: the fragment leads to the root of this certificate.
		set["parentFragment"] = models.ParentFragmentBSON{
			CertificateBytes: fragment.CertificateBytes,
			ShardLeafValue:   fragment.ShardLeafValue,
		}
		set["parentBlockNumber"] = block.ParentBlockNumber
	}
	update := bson.M{}
	if len(block.PartitionView) > 0 {
		set["partitionView"] = block.PartitionView.String()
	} else {
		update["$unset"] = bson.M{"partitionView": ""}
	}
	update["$set"] = set
	return update
}
