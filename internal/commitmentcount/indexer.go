package commitmentcount

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math/big"
	"sync"
	"time"

	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

const (
	defaultPageSize  = 10_000
	stallLogInterval = time.Minute
)

// Store is the counter's storage as the indexer uses it.
type Store interface {
	// Get returns the counter, or nil when none has been written.
	Get(ctx context.Context) (*Counter, error)
	// Create inserts the counter; false when one already exists.
	Create(ctx context.Context, c Counter) (bool, error)
	// Advance moves the counter to `to` only while it still counts through
	// `from`; false when another writer moved it first.
	Advance(ctx context.Context, from *api.BigInt, to Counter) (bool, error)
	// FinalizedLinksAfter returns up to limit finalized blocks numbered in
	// (after, through], ascending; a nil after starts from the lowest block.
	FinalizedLinksAfter(ctx context.Context, after, through *api.BigInt, limit int) ([]BlockLink, error)
	// CountRecordsByBlockProposal counts the records of every (block number,
	// proposalId) pair with a block number in (after, through].
	CountRecordsByBlockProposal(ctx context.Context, after, through *api.BigInt) (map[BlockProposal]uint64, error)
}

// LatestFinalized returns the number of the latest finalized block, or nil
// when there is none (BlockStorage.GetLatestNumber).
type LatestFinalized func(ctx context.Context) (*api.BigInt, error)

// Options tune the walk.
type Options struct {
	PageSize      int                            // blocks read per step; 0 means 10,000
	SweepInterval time.Duration                  // pause between sweeps once caught up
	PageYield     time.Duration                  // pause between pages while catching up
	Active        func(ctx context.Context) bool // nil means always; false skips the step
}

// Status is the indexer's state for metrics.
type Status struct {
	CountedThroughBlock *api.BigInt // the counter as of the last step; nil while none is known
	LatestFinalized     *api.BigInt // the latest finalized block the last step saw
	StalledBefore       *api.BigInt // the block the walk cannot link; nil when not stalled
}

// Indexer advances the commitment counter along finalized blocks, following
// only signed certificate links: block N follows the previously counted block
// P when N's certificate InputRecord.PreviousHash equals P's certificate
// InputRecord.Hash. Missing or abandoned block numbers between them are
// stepped over; anything that does not link stops the walk before it.
type Indexer struct {
	store  Store
	latest LatestFinalized
	opts   Options
	log    *slog.Logger
	now    func() time.Time

	mu               sync.Mutex // guards the fields below: metrics read Status from another goroutine
	status           Status
	stallLoggedBlock string
	stallLoggedAt    time.Time
}

// NewIndexer creates an indexer over store, bounded by latest.
func NewIndexer(store Store, latest LatestFinalized, opts Options, log *logger.Logger) *Indexer {
	if opts.PageSize <= 0 {
		opts.PageSize = defaultPageSize
	}
	return &Indexer{
		store:  store,
		latest: latest,
		opts:   opts,
		log:    log.WithComponent("commitment-count"),
		now:    time.Now,
	}
}

// Step advances through at most one page. Returns how many blocks it counted.
//
// It writes the counter by compare-and-set against the value it read, so a
// step that loses to another indexer counts nothing; the next step re-reads.
// A block that does not link stalls the walk before it: the blocks before it
// are still written, and while stalled each step reads a single block.
func (ix *Indexer) Step(ctx context.Context) (int, error) {
	if ix.opts.Active != nil && !ix.opts.Active(ctx) {
		return 0, nil
	}
	latest, err := ix.latest(ctx)
	if err != nil {
		return 0, fmt.Errorf("reading latest finalized block: %w", err)
	}
	if latest == nil || latest.Int == nil {
		return 0, nil
	}
	ix.mu.Lock()
	ix.status.LatestFinalized = cloneBig(latest)
	ix.mu.Unlock()

	c, err := ix.store.Get(ctx)
	if err != nil {
		return 0, fmt.Errorf("reading commitment counter: %w", err)
	}
	genesis := c == nil
	var (
		after    *api.BigInt
		prevHash []byte
		count    uint64
	)
	if !genesis {
		after, prevHash, count = c.CountedThroughBlock, c.RootHash, c.Count
		ix.mu.Lock()
		ix.status.CountedThroughBlock = cloneBig(after)
		ix.mu.Unlock()
		if after.Cmp(latest.Int) >= 0 {
			return 0, nil
		}
	}

	limit := ix.opts.PageSize
	if ix.stalled() {
		limit = 1
	}
	links, err := ix.store.FinalizedLinksAfter(ctx, after, latest, limit)
	if err != nil {
		return 0, fmt.Errorf("reading finalized block links: %w", err)
	}
	if len(links) == 0 {
		return 0, nil
	}

	countAfter := after
	if genesis {
		countAfter = api.NewBigInt(new(big.Int).Sub(links[0].Number.Int, big.NewInt(1)))
	}
	counts, err := ix.store.CountRecordsByBlockProposal(ctx, countAfter, links[len(links)-1].Number)
	if err != nil {
		return 0, fmt.Errorf("counting records: %w", err)
	}

	var through *api.BigInt
	n, stalled := 0, false
	for i, l := range links {
		hash, reason := follows(l, genesis && i == 0, prevHash)
		if reason != "" {
			ix.stall(ctx, l.Number, reason)
			stalled = true
			break
		}
		count += counts[BlockProposal{Block: l.Number.String(), ProposalID: l.ProposalID}]
		prevHash, through = hash, l.Number
		n++
	}
	if n == 0 {
		return 0, nil
	}

	next := Counter{CountedThroughBlock: through, RootHash: prevHash, Count: count}
	var won bool
	if genesis {
		won, err = ix.store.Create(ctx, next)
	} else {
		won, err = ix.store.Advance(ctx, after, next)
	}
	if err != nil {
		return 0, fmt.Errorf("writing commitment counter through block %s: %w", through, err)
	}
	if !won {
		return 0, nil
	}
	ix.mu.Lock()
	ix.status.CountedThroughBlock = cloneBig(through)
	if !stalled {
		ix.status.StalledBefore = nil
	}
	ix.mu.Unlock()
	return n, nil
}

// Status returns the indexer's state as of its last step.
func (ix *Indexer) Status() Status {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	return Status{
		CountedThroughBlock: cloneBig(ix.status.CountedThroughBlock),
		LatestFinalized:     cloneBig(ix.status.LatestFinalized),
		StalledBefore:       cloneBig(ix.status.StalledBefore),
	}
}

// follows reports whether block l links onto the walk, returning l's
// certificate hash, or why it does not link. first means l is the lowest
// finalized block and no counter exists yet: it must then be genesis.
func follows(l BlockLink, first bool, prevHash []byte) ([]byte, string) {
	prev, hash, err := inputRecordHashes(l.UnicityCertificate)
	switch {
	case err != nil:
		return nil, err.Error()
	case first && len(prev) != 0:
		return nil, "the lowest finalized block is not genesis: its certificate has a previous hash"
	case !first && !bytes.Equal(prev, prevHash):
		return nil, "its certificate previous hash does not equal the last counted block's certificate hash"
	case l.ProposalID == "":
		// get_block_records filters on proposalId, and "" never matches the
		// absent field, so this block's records cannot be identified.
		return nil, "the finalized block has no proposalId"
	}
	return hash, ""
}

func (ix *Indexer) stalled() bool {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	return ix.status.StalledBefore != nil
}

// stall marks the walk stopped before block `before` and logs why, at most
// once a minute for the same block.
func (ix *Indexer) stall(ctx context.Context, before *api.BigInt, reason string) {
	block := before.String()
	now := ix.now()
	ix.mu.Lock()
	ix.status.StalledBefore = cloneBig(before)
	logIt := block != ix.stallLoggedBlock || now.Sub(ix.stallLoggedAt) >= stallLogInterval
	if logIt {
		ix.stallLoggedBlock, ix.stallLoggedAt = block, now
	}
	ix.mu.Unlock()
	if logIt {
		ix.log.WarnContext(ctx, "Commitment count stalled before a finalized block that does not link",
			"block", block, "reason", reason)
	}
}

func cloneBig(b *api.BigInt) *api.BigInt {
	if b == nil || b.Int == nil {
		return nil
	}
	return api.NewBigInt(new(big.Int).Set(b.Int))
}
