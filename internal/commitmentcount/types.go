// Package commitmentcount holds the types shared by the per-shard commitment
// counter: its storage, the indexer that advances it and the readers.
package commitmentcount

import "github.com/unicitynetwork/aggregator-go/pkg/api"

// Counter is the number of leaves certified since genesis, up to and
// including one finalized block.
type Counter struct {
	CountedThroughBlock *api.BigInt // last finalized block included
	RootHash            []byte      // that block's certificate InputRecord.Hash
	Count               uint64
}

// BlockLink is one finalized block as the walk needs it.
type BlockLink struct {
	Number             *api.BigInt
	ProposalID         string
	UnicityCertificate []byte // raw CBOR, as stored
}

// BlockProposal names the records of one proposal under one block number.
type BlockProposal struct {
	Block      string // decimal string of the block number
	ProposalID string
}
