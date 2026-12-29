package models

import (
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/bson/primitive"

	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// Block represents a blockchain block
type Block struct {
	Index    *api.BigInt  `json:"index"`
	ChainID  string       `json:"chainId"`
	ShardID  api.ShardID  `json:"shardId"`
	Version  string       `json:"version"`
	ForkID   string       `json:"forkId"`
	RootHash api.HexBytes `json:"rootHash"`
	// ReferenceTime is the reference time this round's leaves were built under,
	// pinned when the round started and reported as the input record timestamp.
	ReferenceTime uint64 `json:"referenceTime"`
	// ProposalBaseRoot is the SMT snapshot root before applying this proposal.
	// Legacy proposal rows omit it and must be replay-checked before resending.
	ProposalBaseRoot api.HexBytes `json:"-"`
	// ShardRoots are the shard roots a parent proposal applies to its base root. They are stored with
	// the proposal only: a finalized block has them in the shard states.
	ShardRoots          []ShardRoot    `json:"-"`
	PreviousBlockHash   api.HexBytes   `json:"previousBlockHash"`
	NoDeletionProofHash api.HexBytes   `json:"noDeletionProofHash"`
	CreatedAt           *api.Timestamp `json:"createdAt"`
	UnicityCertificate  api.HexBytes   `json:"unicityCertificate"`
	// PartitionView is the optional validated PartitionViewV1 CBOR received with
	// exactly this block's UnicityCertificate. Set only together with that UC.
	PartitionView     api.HexBytes                 `json:"-"`
	ParentFragment    *api.ParentInclusionFragment `json:"parentFragment,omitempty"`    // child mode only
	ParentBlockNumber uint64                       `json:"parentBlockNumber,omitempty"` // child mode only
	Finalized         bool                         `json:"finalized"`                   // true when all data is persisted
	Status            string                       `json:"status"`
	ProposalID        string                       `json:"proposalId,omitempty"`
}

// ShardRoot is the state root of one child shard in a parent proposal.
type ShardRoot struct {
	ShardID  api.ShardID
	RootHash api.HexBytes
}

// ShardRootBSON is the BSON representation of ShardRoot.
type ShardRootBSON struct {
	ShardID  api.ShardID `bson:"shardId"`
	RootHash string      `bson:"rootHash"`
}

// BlockBSON represents the BSON version of Block for MongoDB storage
type BlockBSON struct {
	Index               primitive.Decimal128 `bson:"index"`
	ChainID             string               `bson:"chainId"`
	ShardID             api.ShardID          `bson:"shardId"`
	Version             string               `bson:"version"`
	ForkID              string               `bson:"forkId"`
	RootHash            string               `bson:"rootHash"`
	ReferenceTime       uint64               `bson:"referenceTime"`
	ProposalBaseRoot    string               `bson:"proposalBaseRoot,omitempty"`
	ShardRoots          []ShardRootBSON      `bson:"shardRoots,omitempty"` // parent proposals only
	PreviousBlockHash   string               `bson:"previousBlockHash"`
	NoDeletionProofHash string               `bson:"noDeletionProofHash,omitempty"`
	CreatedAt           time.Time            `bson:"createdAt"`
	UnicityCertificate  string               `bson:"unicityCertificate"`
	PartitionView       string               `bson:"partitionView,omitempty"`
	ParentFragment      *ParentFragmentBSON  `bson:"parentFragment,omitempty"` // child mode only
	ParentBlockNumber   uint64               `bson:"parentBlockNumber,omitempty"`
	Finalized           bool                 `bson:"finalized"`
	Status              string               `bson:"status,omitempty"`
	ProposalID          string               `bson:"proposalId,omitempty"`
}

// ParentFragmentBSON is the BSON representation of ParentInclusionFragment.
type ParentFragmentBSON struct {
	CertificateBytes []byte `bson:"certificateBytes"`
	ShardLeafValue   []byte `bson:"shardLeafValue"`
}

// ToBSON converts Block to BlockBSON for MongoDB storage
func (b *Block) ToBSON() (*BlockBSON, error) {
	indexDecimal, err := primitive.ParseDecimal128(b.Index.String())
	if err != nil {
		return nil, fmt.Errorf("error converting block index to decimal-128: %w", err)
	}
	var parentFragment *ParentFragmentBSON
	if b.ParentFragment != nil {
		parentFragment = &ParentFragmentBSON{
			CertificateBytes: append([]byte(nil), b.ParentFragment.CertificateBytes...),
			ShardLeafValue:   append([]byte(nil), b.ParentFragment.ShardLeafValue...),
		}
	}
	var shardRoots []ShardRootBSON
	for _, shard := range b.ShardRoots {
		shardRoots = append(shardRoots, ShardRootBSON{ShardID: shard.ShardID, RootHash: shard.RootHash.String()})
	}
	return &BlockBSON{
		Index:               indexDecimal,
		ChainID:             b.ChainID,
		ShardID:             b.ShardID,
		Version:             b.Version,
		ForkID:              b.ForkID,
		RootHash:            b.RootHash.String(),
		ReferenceTime:       b.ReferenceTime,
		ProposalBaseRoot:    b.ProposalBaseRoot.String(),
		ShardRoots:          shardRoots,
		PreviousBlockHash:   b.PreviousBlockHash.String(),
		NoDeletionProofHash: b.NoDeletionProofHash.String(),
		CreatedAt:           b.CreatedAt.Time,
		UnicityCertificate:  b.UnicityCertificate.String(),
		PartitionView:       b.PartitionView.String(),
		ParentFragment:      parentFragment,
		ParentBlockNumber:   b.ParentBlockNumber,
		Finalized:           b.Finalized,
		Status:              b.Status,
		ProposalID:          b.ProposalID,
	}, nil
}

// FromBSON converts BlockBSON back to Block
func (bb *BlockBSON) FromBSON() (*Block, error) {
	index, err := api.NewBigIntFromString(bb.Index.String())
	if err != nil {
		return nil, fmt.Errorf("failed to parse index: %w", err)
	}

	rootHash, err := api.NewHexBytesFromString(bb.RootHash)
	if err != nil {
		return nil, fmt.Errorf("failed to parse rootHash: %w", err)
	}

	var proposalBaseRoot api.HexBytes
	if bb.ProposalBaseRoot != "" {
		proposalBaseRoot, err = api.NewHexBytesFromString(bb.ProposalBaseRoot)
		if err != nil {
			return nil, fmt.Errorf("failed to parse proposalBaseRoot: %w", err)
		}
	}

	var shardRoots []ShardRoot
	for _, shard := range bb.ShardRoots {
		root, err := api.NewHexBytesFromString(shard.RootHash)
		if err != nil {
			return nil, fmt.Errorf("failed to parse root of shard %d: %w", shard.ShardID, err)
		}
		shardRoots = append(shardRoots, ShardRoot{ShardID: shard.ShardID, RootHash: root})
	}

	previousBlockHash, err := api.NewHexBytesFromString(bb.PreviousBlockHash)
	if err != nil {
		return nil, fmt.Errorf("failed to parse previousBlockHash: %w", err)
	}

	unicityCertificate, err := api.NewHexBytesFromString(bb.UnicityCertificate)
	if err != nil {
		return nil, fmt.Errorf("failed to parse unicityCertificate: %w", err)
	}

	partitionView, err := api.NewHexBytesFromString(bb.PartitionView)
	if err != nil {
		return nil, fmt.Errorf("failed to parse partitionView: %w", err)
	}
	if len(partitionView) == 0 {
		partitionView = nil
	}

	var parentFragment *api.ParentInclusionFragment
	if bb.ParentFragment != nil {
		parentFragment = &api.ParentInclusionFragment{
			CertificateBytes: append([]byte(nil), bb.ParentFragment.CertificateBytes...),
			ShardLeafValue:   append([]byte(nil), bb.ParentFragment.ShardLeafValue...),
		}
	}

	noDeletionProofHash, err := api.NewHexBytesFromString(bb.NoDeletionProofHash)
	if err != nil {
		return nil, fmt.Errorf("failed to parse noDeletionProofHash: %w", err)
	}

	return &Block{
		Index:               index,
		ChainID:             bb.ChainID,
		ShardID:             bb.ShardID,
		Version:             bb.Version,
		ForkID:              bb.ForkID,
		RootHash:            rootHash,
		ReferenceTime:       bb.ReferenceTime,
		ProposalBaseRoot:    proposalBaseRoot,
		ShardRoots:          shardRoots,
		PreviousBlockHash:   previousBlockHash,
		NoDeletionProofHash: noDeletionProofHash,
		CreatedAt:           api.NewTimestamp(bb.CreatedAt),
		UnicityCertificate:  unicityCertificate,
		PartitionView:       partitionView,
		ParentFragment:      parentFragment,
		ParentBlockNumber:   bb.ParentBlockNumber,
		Finalized:           bb.Finalized,
		Status:              bb.Status,
		ProposalID:          bb.ProposalID,
	}, nil
}

// NewBlock creates a new block
func NewBlock(index *api.BigInt, chainID string, shardID api.ShardID, version, forkID string, rootHash, previousBlockHash, uc api.HexBytes, referenceTime uint64) *Block {
	return &Block{
		Index:              index,
		ChainID:            chainID,
		ShardID:            shardID,
		Version:            version,
		ForkID:             forkID,
		RootHash:           rootHash,
		ReferenceTime:      referenceTime,
		PreviousBlockHash:  previousBlockHash,
		CreatedAt:          api.Now(),
		UnicityCertificate: uc,
	}
}

// NewChildBlock creates a block for child mode with required parent proof metadata.
func NewChildBlock(index *api.BigInt, chainID string, shardID api.ShardID, version, forkID string, rootHash, previousBlockHash, uc api.HexBytes, referenceTime uint64, parentFragment *api.ParentInclusionFragment, parentBlockNumber uint64) *Block {
	block := NewBlock(index, chainID, shardID, version, forkID, rootHash, previousBlockHash, uc, referenceTime)
	block.ParentFragment = parentFragment
	block.ParentBlockNumber = parentBlockNumber
	return block
}
