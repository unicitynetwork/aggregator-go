package mongodb

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/storage/interfaces"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

const commitmentCollection = "commitments"

// CommitmentStorage implements certification request storage for MongoDB
type CommitmentStorage struct {
	collection *mongo.Collection
}

// NewCommitmentStorage creates a new certification request storage instance
func NewCommitmentStorage(db *mongo.Database) *CommitmentStorage {
	return &CommitmentStorage{
		collection: db.Collection(commitmentCollection),
	}
}

// Store stores a new commitment
func (cs *CommitmentStorage) Store(ctx context.Context, commitment *models.CertificationRequest) error {
	request := commitment.ToBSON()
	_, err := cs.collection.InsertOne(ctx, request)
	if !mongo.IsDuplicateKeyError(err) {
		if err != nil {
			return fmt.Errorf("failed to store commitment: %w", err)
		}
		return nil
	}

	reopened, reopenErr := cs.reopenLostCommitment(ctx, request, commitment.StateID)
	if reopenErr != nil {
		return fmt.Errorf("failed to reopen commitment: %w: %w", interfaces.ErrDuplicateKey, reopenErr)
	}
	if reopened {
		return nil
	}
	return fmt.Errorf("failed to store commitment: %w: %w", interfaces.ErrDuplicateKey, err)
}

// reopenLostCommitment handles rows the old round manager acknowledged before finalization.
// Only the same signed request can reopen a row. A new admission renews a service-assigned
// timeout, while the signed deadline, if present, is unchanged.
func (cs *CommitmentStorage) reopenLostCommitment(ctx context.Context, request *models.CertificationRequestBSON, stateID api.StateID) (bool, error) {
	data := request.CertificationData
	filter := bson.M{
		"stateId":                           request.StateID,
		"version":                           request.Version,
		"certificationData.ownerPredicate":  data.OwnerPredicate,
		"certificationData.sourceStateHash": data.SourceStateHash,
		"certificationData.transactionHash": data.TransactionHash,
		"certificationData.expiresAt":       data.ExpiresAt,
		"certificationData.witness":         data.Witness,
		"processedAt":                       bson.M{"$exists": true},
	}
	var row struct {
		ID          primitive.ObjectID `bson:"_id"`
		ProcessedAt time.Time          `bson:"processedAt"`
	}
	err := cs.collection.FindOne(ctx, filter, options.FindOne().SetProjection(bson.M{"processedAt": 1})).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	record, err := NewAggregatorRecordStorage(cs.collection.Database()).GetByStateID(ctx, stateID)
	if err != nil || record != nil {
		return false, err
	}

	// Compare the acknowledgement we read, so a concurrent retry or a newer
	// acknowledgement wins. Any finalization concurrent with this update also
	// makes the state ineligible for a second leaf.
	result, err := cs.collection.UpdateOne(ctx, bson.M{"_id": row.ID, "processedAt": row.ProcessedAt}, bson.M{
		"$unset": bson.M{"processedAt": ""},
		"$set":   bson.M{"effectiveTimeout": request.EffectiveTimeout},
	})
	return err == nil && result.ModifiedCount == 1, err
}

// GetByStateID retrieves a certification request by state ID
func (cs *CommitmentStorage) GetByStateID(ctx context.Context, stateID api.StateID) (*models.CertificationRequest, error) {
	var commitmentBSON models.CertificationRequestBSON
	err := cs.collection.FindOne(ctx, bson.M{"stateId": stateID.String()}).Decode(&commitmentBSON)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get certification request by state ID: %w", err)
	}

	commitment, err := commitmentBSON.FromBSON()
	if err != nil {
		return nil, fmt.Errorf("failed to convert certification request from BSON: %w", err)
	}

	return commitment, nil
}

// GetUnprocessedBatch retrieves a batch of unprocessed commitments
func (cs *CommitmentStorage) GetUnprocessedBatch(ctx context.Context, limit int) ([]*models.CertificationRequest, error) {
	commitments, _, err := cs.GetUnprocessedBatchWithCursor(ctx, "", limit)
	return commitments, err
}

// GetUnprocessedBatchWithCursor retrieves a batch of unprocessed commitments with cursor-based pagination
func (cs *CommitmentStorage) GetUnprocessedBatchWithCursor(ctx context.Context, lastID string, limit int) ([]*models.CertificationRequest, string, error) {
	filter := bson.M{"processedAt": bson.M{"$exists": false}}

	// If we have a cursor, only get commitments after that ID
	if lastID != "" {
		objID, err := primitive.ObjectIDFromHex(lastID)
		if err == nil {
			filter["_id"] = bson.M{"$gt": objID}
		}
	}

	opts := options.Find().
		SetLimit(int64(limit)).
		SetSort(bson.M{"_id": 1}) // Sort by ID for stable cursor

	cursor, err := cs.collection.Find(ctx, filter, opts)
	if err != nil {
		return nil, "", fmt.Errorf("failed to find unprocessed commitments: %w", err)
	}
	defer cursor.Close(ctx)

	var commitments []*models.CertificationRequest
	var newCursor string

	for cursor.Next(ctx) {
		var commitmentBSON models.CertificationRequestBSON
		if err := cursor.Decode(&commitmentBSON); err != nil {
			return nil, "", fmt.Errorf("failed to decode commitment: %w", err)
		}
		commitment, err := commitmentBSON.FromBSON()
		if err != nil {
			return nil, "", fmt.Errorf("failed to convert certification request from BSON: %w", err)
		}

		commitments = append(commitments, commitment)
		// Update cursor to the last fetched ID
		if commitment.ID != primitive.NilObjectID {
			newCursor = commitment.ID.Hex()
		}
	}

	if err := cursor.Err(); err != nil {
		return nil, "", fmt.Errorf("cursor error: %w", err)
	}

	return commitments, newCursor, nil
}

// MarkProcessed marks commitments as processed
func (cs *CommitmentStorage) MarkProcessed(ctx context.Context, entries []interfaces.CertificationRequestAck) error {
	if len(entries) == 0 {
		return nil
	}

	stateIDs := make([]string, len(entries))
	for i, entry := range entries {
		stateIDs[i] = entry.StateID.String()
	}

	filter := bson.M{"stateId": bson.M{"$in": stateIDs}, "processedAt": bson.M{"$exists": false}}
	update := bson.M{"$set": bson.M{"processedAt": time.Now()}}

	_, err := cs.collection.UpdateMany(ctx, filter, update)
	if err != nil {
		return fmt.Errorf("failed to mark commitments as processed: %w", err)
	}

	return nil
}

// Discard removes the exact queue rows, so a stale delivery cannot delete a
// replacement request for the same state.
func (cs *CommitmentStorage) Discard(ctx context.Context, requests []*models.CertificationRequest) ([]*models.CertificationRequest, error) {
	retired := make([]*models.CertificationRequest, 0, len(requests))
	for _, request := range requests {
		if request.ID.IsZero() {
			continue
		}
		// A stale delivery can predate recovery of this same row, which may
		// have renewed its service-assigned deadline.
		deadline := any(request.EffectiveTimeout)
		if request.EffectiveTimeout == 0 {
			deadline = bson.M{"$in": bson.A{0, nil}}
		}
		filter := bson.M{
			"_id": request.ID, "effectiveTimeout": deadline,
			"processedAt": bson.M{"$exists": false},
		}
		err := cs.collection.FindOneAndDelete(ctx, filter, options.FindOneAndDelete().SetProjection(bson.M{"_id": 1})).Err()
		if errors.Is(err, mongo.ErrNoDocuments) {
			continue
		}
		if err != nil {
			return retired, fmt.Errorf("failed to discard commitment: %w", err)
		}
		retired = append(retired, request)
	}
	return retired, nil
}

// Delete removes processed commitments
func (cs *CommitmentStorage) Delete(ctx context.Context, stateIDs []api.StateID) error {
	if len(stateIDs) == 0 {
		return nil
	}

	stateIDStrings := make([]string, len(stateIDs))
	for i, stateID := range stateIDs {
		stateIDStrings[i] = stateID.String()
	}

	filter := bson.M{"stateId": bson.M{"$in": stateIDStrings}}
	_, err := cs.collection.DeleteMany(ctx, filter)
	if err != nil {
		return fmt.Errorf("failed to delete commitments: %w", err)
	}

	return nil
}

// Count returns the total number of commitments
func (cs *CommitmentStorage) Count(ctx context.Context) (int64, error) {
	count, err := cs.collection.CountDocuments(ctx, bson.M{})
	if err != nil {
		return 0, fmt.Errorf("failed to count commitments: %w", err)
	}
	return count, nil
}

// CountUnprocessed returns the number of unprocessed commitments
func (cs *CommitmentStorage) CountUnprocessed(ctx context.Context) (int64, error) {
	filter := bson.M{"processedAt": bson.M{"$exists": false}}
	count, err := cs.collection.CountDocuments(ctx, filter)
	if err != nil {
		return 0, fmt.Errorf("failed to count unprocessed commitments: %w", err)
	}
	return count, nil
}

// GetAllPending retrieves all unprocessed commitments (for crash recovery)
func (cs *CommitmentStorage) GetAllPending(ctx context.Context) ([]*models.CertificationRequest, error) {
	filter := bson.M{"processedAt": bson.M{"$exists": false}}
	return cs.findCommitments(ctx, filter)
}

// GetByStateIDs retrieves certification requests matching the given state IDs.
func (cs *CommitmentStorage) GetByStateIDs(ctx context.Context, stateIDs []api.StateID) (map[string]*models.CertificationRequest, error) {
	if len(stateIDs) == 0 {
		return make(map[string]*models.CertificationRequest), nil
	}

	stateIDStrings := make([]string, len(stateIDs))
	for i, stateID := range stateIDs {
		stateIDStrings[i] = stateID.String()
	}

	filter := bson.M{"stateId": bson.M{"$in": stateIDStrings}}
	commitments, err := cs.findCommitments(ctx, filter)
	if err != nil {
		return nil, err
	}

	result := make(map[string]*models.CertificationRequest, len(commitments))
	for _, c := range commitments {
		result[c.StateID.String()] = c
	}
	return result, nil
}

func (cs *CommitmentStorage) findCommitments(ctx context.Context, filter bson.M) ([]*models.CertificationRequest, error) {
	cursor, err := cs.collection.Find(ctx, filter)
	if err != nil {
		return nil, fmt.Errorf("failed to get commitments: %w", err)
	}
	defer cursor.Close(ctx)

	var commitments []*models.CertificationRequest
	for cursor.Next(ctx) {
		var commitmentBSON models.CertificationRequestBSON
		if err := cursor.Decode(&commitmentBSON); err != nil {
			return nil, fmt.Errorf("failed to decode commitment: %w", err)
		}
		commitment, err := commitmentBSON.FromBSON()
		if err != nil {
			return nil, fmt.Errorf("failed to convert from BSON: %w", err)
		}
		commitments = append(commitments, commitment)
	}
	return commitments, cursor.Err()
}

// Initialize initializes the certification request storage (no-op for MongoDB)
func (cs *CommitmentStorage) Initialize(ctx context.Context) error {
	return nil
}

// StreamCertificationRequests is not supported for MongoDB - use GetUnprocessedBatchWithCursor instead
func (cs *CommitmentStorage) StreamCertificationRequests(ctx context.Context, commitmentChan chan<- *models.CertificationRequest) error {
	return fmt.Errorf("StreamCertificationRequests not supported for MongoDB - use GetUnprocessedBatchWithCursor for polling")
}

// Close closes the certification request storage (no-op for MongoDB as connection is managed by Storage)
func (cs *CommitmentStorage) Close(ctx context.Context) error {
	return nil
}

// CreateIndexes creates necessary indexes for the certification request collection
func (cs *CommitmentStorage) CreateIndexes(ctx context.Context) error {
	indexes := []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "stateId", Value: 1}},
			Options: options.Index().SetUnique(true),
		},
		{
			Keys: bson.D{{Key: "createdAt", Value: 1}},
		},
		{
			Keys: bson.D{{Key: "processedAt", Value: 1}},
		},
		{
			Keys: bson.D{
				{Key: "processedAt", Value: 1},
				{Key: "createdAt", Value: 1},
			},
		},
	}

	_, err := cs.collection.Indexes().CreateMany(ctx, indexes)
	if err != nil {
		return fmt.Errorf("failed to create indexes: %w", err)
	}

	return nil
}
