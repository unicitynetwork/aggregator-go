package mongodb

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/unicitynetwork/aggregator-go/internal/commitmentcount"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

const (
	commitmentCountCollection = "commitment_count"
	commitmentCountDocID      = "since_genesis"

	// commitmentCountMaxTime is the server's time limit (maxTimeMS) for one
	// link read or record count. It is below the default 30 s socket timeout
	// (MONGODB_SOCKET_TIMEOUT), so the server stops a query the client has
	// given up on instead of scanning on; the indexer then retries with a
	// smaller page.
	commitmentCountMaxTime = 20 * time.Second
)

// CommitmentCountStorage keeps the per-shard count of leaves certified since genesis.
type CommitmentCountStorage struct {
	collection       *mongo.Collection
	blockCollection  *mongo.Collection
	recordCollection *mongo.Collection
}

// NewCommitmentCountStorage creates a commitment count storage instance.
func NewCommitmentCountStorage(db *mongo.Database) *CommitmentCountStorage {
	return &CommitmentCountStorage{
		collection:       db.Collection(commitmentCountCollection),
		blockCollection:  db.Collection(blockCollection),
		recordCollection: db.Collection(aggregatorRecordCollection),
	}
}

type commitmentCountBSON struct {
	ID                  string               `bson:"_id"`
	CountedThroughBlock primitive.Decimal128 `bson:"countedThroughBlock"`
	RootHash            string               `bson:"rootHash"`
	Count               int64                `bson:"count"`
	UpdatedAt           time.Time            `bson:"updatedAt"`
}

func newCommitmentCountBSON(c commitmentcount.Counter) (*commitmentCountBSON, error) {
	if c.CountedThroughBlock == nil || c.CountedThroughBlock.Int == nil {
		return nil, errors.New("counter has no countedThroughBlock")
	}
	if c.Count > math.MaxInt64 {
		return nil, fmt.Errorf("commitment count %d exceeds int64", c.Count)
	}
	return &commitmentCountBSON{
		ID:                  commitmentCountDocID,
		CountedThroughBlock: bigIntToDecimal128(c.CountedThroughBlock),
		RootHash:            hex.EncodeToString(c.RootHash),
		Count:               int64(c.Count),
		UpdatedAt:           time.Now(),
	}, nil
}

// Get returns the counter, or nil when none has been written.
func (s *CommitmentCountStorage) Get(ctx context.Context) (*commitmentcount.Counter, error) {
	var doc commitmentCountBSON
	err := s.collection.FindOne(ctx, bson.M{"_id": commitmentCountDocID}).Decode(&doc)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get commitment count: %w", err)
	}
	through, err := api.NewBigIntFromString(doc.CountedThroughBlock.String())
	if err != nil {
		return nil, fmt.Errorf("failed to parse countedThroughBlock: %w", err)
	}
	rootHash, err := hex.DecodeString(doc.RootHash)
	if err != nil {
		return nil, fmt.Errorf("failed to decode commitment count rootHash: %w", err)
	}
	if doc.Count < 0 {
		return nil, fmt.Errorf("negative commitment count %d", doc.Count)
	}
	return &commitmentcount.Counter{
		CountedThroughBlock: through,
		RootHash:            rootHash,
		Count:               uint64(doc.Count),
	}, nil
}

// Create inserts the counter. It returns false when one already exists.
func (s *CommitmentCountStorage) Create(ctx context.Context, c commitmentcount.Counter) (bool, error) {
	doc, err := newCommitmentCountBSON(c)
	if err != nil {
		return false, err
	}
	if _, err := s.collection.InsertOne(ctx, doc); err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return false, nil
		}
		return false, fmt.Errorf("failed to create commitment count: %w", err)
	}
	return true, nil
}

// Advance moves the counter to `to` only while it still counts through `from`.
// It returns false when another writer got there first.
func (s *CommitmentCountStorage) Advance(ctx context.Context, from *api.BigInt, to commitmentcount.Counter) (bool, error) {
	if from == nil || from.Int == nil {
		return false, errors.New("advance needs the block the counter currently counts through")
	}
	doc, err := newCommitmentCountBSON(to)
	if err != nil {
		return false, err
	}
	filter := bson.M{"_id": commitmentCountDocID, "countedThroughBlock": bigIntToDecimal128(from)}
	update := bson.M{"$set": bson.M{
		"countedThroughBlock": doc.CountedThroughBlock,
		"rootHash":            doc.RootHash,
		"count":               doc.Count,
		"updatedAt":           doc.UpdatedAt,
	}}
	res, err := s.collection.UpdateOne(ctx, filter, update)
	if err != nil {
		return false, fmt.Errorf("failed to advance commitment count: %w", err)
	}
	return res.MatchedCount == 1, nil
}

// FinalizedLinksAfter returns up to limit finalized blocks numbered in
// (after, through], ascending. A nil after starts from the lowest block.
// Only the fields the walk needs are read: blocks carry large partition views.
//
// A stored certificate that cannot be read (not a hex string) comes back
// empty, so the walk stalls before that block, naming it, instead of failing
// every page that reaches it. A block number that cannot be read fails the
// page: the block cannot be placed.
func (s *CommitmentCountStorage) FinalizedLinksAfter(ctx context.Context, after, through *api.BigInt, limit int) ([]commitmentcount.BlockLink, error) {
	index := bson.M{"$lte": bigIntToDecimal128(through)}
	if after != nil {
		index["$gt"] = bigIntToDecimal128(after)
	}
	opts := options.Find().
		SetSort(bson.D{{Key: "index", Value: 1}}).
		SetLimit(int64(limit)).
		SetProjection(bson.M{"index": 1, "proposalId": 1, "unicityCertificate": 1}).
		SetMaxTime(commitmentCountMaxTime)
	cursor, err := s.blockCollection.Find(ctx, bson.M{"index": index, "finalized": true}, opts)
	if err != nil {
		return nil, fmt.Errorf("failed to find finalized block links: %w", err)
	}
	defer cursor.Close(ctx)

	var links []commitmentcount.BlockLink
	for cursor.Next(ctx) {
		var doc struct {
			Index              primitive.Decimal128 `bson:"index"`
			ProposalID         string               `bson:"proposalId"`
			UnicityCertificate bson.RawValue        `bson:"unicityCertificate"`
		}
		if err := cursor.Decode(&doc); err != nil {
			return nil, fmt.Errorf("failed to decode block link: %w", err)
		}
		number, err := api.NewBigIntFromString(doc.Index.String())
		if err != nil {
			return nil, fmt.Errorf("failed to parse block link number: %w", err)
		}
		var uc []byte
		if s, ok := doc.UnicityCertificate.StringValueOK(); ok {
			if b, err := api.NewHexBytesFromString(s); err == nil {
				uc = b
			}
		}
		links = append(links, commitmentcount.BlockLink{Number: number, ProposalID: doc.ProposalID, UnicityCertificate: uc})
	}
	if err := cursor.Err(); err != nil {
		return nil, fmt.Errorf("block link cursor error: %w", err)
	}
	return links, nil
}

// CountRecordsByBlockProposal counts the aggregator records of every
// (block number, proposalId) pair with a block number in (after, through].
// A nil after starts from the lowest block.
func (s *CommitmentCountStorage) CountRecordsByBlockProposal(ctx context.Context, after, through *api.BigInt) (map[commitmentcount.BlockProposal]uint64, error) {
	number := bson.M{"$lte": bigIntToDecimal128(through)}
	if after != nil {
		number["$gt"] = bigIntToDecimal128(after)
	}
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: bson.M{"blockNumber": number}}},
		{{Key: "$group", Value: bson.M{
			"_id": bson.M{"b": "$blockNumber", "p": "$proposalId"},
			"n":   bson.M{"$sum": 1},
		}}},
	}
	cursor, err := s.recordCollection.Aggregate(ctx, pipeline, options.Aggregate().SetMaxTime(commitmentCountMaxTime))
	if err != nil {
		return nil, fmt.Errorf("failed to count records by block and proposal: %w", err)
	}
	defer cursor.Close(ctx)

	counts := make(map[commitmentcount.BlockProposal]uint64)
	for cursor.Next(ctx) {
		var doc struct {
			ID struct {
				Block      primitive.Decimal128 `bson:"b"`
				ProposalID string               `bson:"p"` // absent (stored empty) decodes to ""
			} `bson:"_id"`
			N int64 `bson:"n"`
		}
		if err := cursor.Decode(&doc); err != nil {
			return nil, fmt.Errorf("failed to decode record count: %w", err)
		}
		counts[commitmentcount.BlockProposal{Block: doc.ID.Block.String(), ProposalID: doc.ID.ProposalID}] += uint64(doc.N)
	}
	if err := cursor.Err(); err != nil {
		return nil, fmt.Errorf("record count cursor error: %w", err)
	}
	return counts, nil
}
