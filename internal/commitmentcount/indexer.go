package commitmentcount

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"log/slog"
	"math/big"
	"sync"
	"time"

	"github.com/unicitynetwork/aggregator-go/internal/config"
	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/metrics"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

const (
	defaultPageSize      = 10_000
	defaultSweepInterval = 5 * time.Second
	stallLogInterval     = time.Minute
	stepWarnInterval     = time.Minute
	maxRetryBackoff      = time.Minute // the longest Run waits after failed steps
)

// Enabled reports whether this node keeps the commitment count: BFT is
// enabled, the mode is standalone or bft-shard, and COMMITMENT_COUNT_ENABLED
// is on.
func Enabled(cfg *config.Config) bool {
	if cfg == nil || !cfg.BFT.Enabled || !cfg.CommitmentCount.Enabled {
		return false
	}
	switch cfg.Sharding.Mode {
	case config.ShardingModeStandalone, config.ShardingModeBFTShard:
		return true
	}
	return false
}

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
	PageSize      int                            // most blocks read per step; 0 means 10,000
	SweepInterval time.Duration                  // Run steps at least this often; 0 means 5 s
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

	nudge chan struct{} // capacity 1: pending nudges coalesce

	mu            sync.Mutex // guards the fields below: metrics read Status from another goroutine
	status        Status
	stallSince    time.Time // when the walk first stopped before status.StalledBefore
	stallLoggedAt time.Time // when that stall was last logged; zero when not yet
	stepWarnedAt  time.Time // when a failing step was last logged

	// Run's response to failing steps. pageLimit is the page the next step
	// reads while not stalled: Options.PageSize, halved by each failed step and
	// doubled back by each successful one. backoff is the wait after the last
	// failed step and retryAt the time before which Run does not step; both
	// are zero after a successful step.
	pageLimit int
	backoff   time.Duration
	retryAt   time.Time
}

// NewIndexer creates an indexer over store, bounded by latest.
func NewIndexer(store Store, latest LatestFinalized, opts Options, log *logger.Logger) *Indexer {
	if opts.PageSize <= 0 {
		opts.PageSize = defaultPageSize
	}
	if opts.SweepInterval <= 0 {
		opts.SweepInterval = defaultSweepInterval
	}
	return &Indexer{
		store:     store,
		latest:    latest,
		opts:      opts,
		log:       log.WithComponent("commitment-count"),
		now:       time.Now,
		nudge:     make(chan struct{}, 1),
		pageLimit: opts.PageSize,
	}
}

// Nudge asks Run to step now instead of at the next sweep. It never blocks:
// a nudge made while another is pending is merged into it.
func (ix *Indexer) Nudge() {
	select {
	case ix.nudge <- struct{}{}:
	default:
	}
}

// Run advances the counter until ctx is done. It waits for a nudge or the
// next sweep, then steps page after page, pausing PageYield between pages,
// until a step counts nothing. The metrics gauges are set from Status after
// every step.
//
// A failed step is logged as a warning at most once a minute and backs off:
// Run ignores nudges and sweeps until the sweep interval has passed, twice
// that after a second consecutive failure, and so on up to a minute. Each
// consecutive failure also halves the page the next step reads, down to one
// block, and each successful step doubles it back up to PageSize: a page too
// dense to read within the server's time limit is retried smaller instead of
// failing the same way at the round rate. A successful step ends the backoff.
func (ix *Indexer) Run(ctx context.Context) {
	sweep := time.NewTicker(ix.opts.SweepInterval)
	defer sweep.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ix.nudge:
		case <-sweep.C:
		}
		if ix.backingOff() {
			continue
		}
		ix.catchUp(ctx)
	}
}

// catchUp steps while steps count blocks.
func (ix *Indexer) catchUp(ctx context.Context) {
	for ctx.Err() == nil {
		n, err := ix.Step(ctx)
		ix.setGauges()
		if err != nil {
			if ctx.Err() == nil {
				ix.stepFailed(ctx, err)
			}
			return
		}
		ix.stepSucceeded()
		if n == 0 || !ix.pause(ctx, ix.opts.PageYield) {
			return
		}
	}
}

// backingOff reports whether a failed step's retry time is still ahead.
func (ix *Indexer) backingOff() bool {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	return !ix.retryAt.IsZero() && ix.now().Before(ix.retryAt)
}

// stepFailed backs off and shrinks the next page, then warns.
func (ix *Indexer) stepFailed(ctx context.Context, err error) {
	ix.mu.Lock()
	if ix.backoff == 0 {
		ix.backoff = ix.opts.SweepInterval
	} else {
		ix.backoff *= 2
	}
	if ix.backoff > maxRetryBackoff {
		ix.backoff = maxRetryBackoff
	}
	ix.retryAt = ix.now().Add(ix.backoff)
	ix.pageLimit = max(ix.pageLimit/2, 1)
	backoff, pageLimit := ix.backoff, ix.pageLimit
	ix.mu.Unlock()
	ix.warnStepFailed(ctx, err, backoff, pageLimit)
}

// stepSucceeded ends any backoff and grows the next page back toward PageSize.
func (ix *Indexer) stepSucceeded() {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	ix.backoff, ix.retryAt = 0, time.Time{}
	ix.pageLimit = min(ix.pageLimit*2, ix.opts.PageSize)
}

// pause waits d, or less when ctx ends; false when ctx ended.
func (ix *Indexer) pause(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (ix *Indexer) warnStepFailed(ctx context.Context, err error, retryIn time.Duration, pageLimit int) {
	now := ix.now()
	ix.mu.Lock()
	logIt := ix.stepWarnedAt.IsZero() || now.Sub(ix.stepWarnedAt) >= stepWarnInterval
	if logIt {
		ix.stepWarnedAt = now
	}
	ix.mu.Unlock()
	if logIt {
		ix.log.WarnContext(ctx, "Commitment count step failed; retrying after a backoff",
			"error", err.Error(), "retryIn", retryIn.String(), "nextPageLimit", pageLimit)
	}
}

// setGauges publishes Status. Block and lag are left as they are while no
// counter is known.
func (ix *Indexer) setGauges() {
	st := ix.Status()
	if st.CountedThroughBlock != nil {
		metrics.CommitmentCountBlock.Set(bigFloat(st.CountedThroughBlock.Int))
		if st.LatestFinalized != nil {
			lag := new(big.Int).Sub(st.LatestFinalized.Int, st.CountedThroughBlock.Int)
			if lag.Sign() < 0 {
				// The counter is ahead of the head: the walk is stalled
				// (stallAhead), and the stalled gauge reports it.
				lag.SetInt64(0)
			}
			metrics.CommitmentCountLagBlocks.Set(bigFloat(lag))
		}
	}
	stalled := 0.0
	if st.StalledBefore != nil {
		stalled = 1
	}
	metrics.CommitmentCountStalled.Set(stalled)
}

func bigFloat(b *big.Int) float64 {
	f, _ := new(big.Float).SetInt(b).Float64()
	return f
}

// Step advances through at most one page. Returns how many blocks it counted.
//
// The page is PageSize blocks, or fewer while Run is recovering from failed
// steps. It writes the counter by compare-and-set against the value it read,
// so a step that loses to another indexer counts nothing; the next step
// re-reads. A block that does not link stalls the walk before it: the blocks
// before it are still written, and while stalled each step reads a single
// block. A counter ahead of the latest finalized block stalls the walk too.
func (ix *Indexer) Step(ctx context.Context) (int, error) {
	if ix.opts.Active != nil && !ix.opts.Active(ctx) {
		return 0, nil
	}
	// The counter is read before the latest finalized block. That block only
	// grows and the counter only advances to finalized blocks, so a counter
	// read first is never ahead of it, even when another indexer finalizes
	// and counts blocks between the two reads.
	c, err := ix.store.Get(ctx)
	if err != nil {
		return 0, fmt.Errorf("reading commitment counter: %w", err)
	}
	latest, err := ix.latest(ctx)
	if err != nil {
		return 0, fmt.Errorf("reading latest finalized block: %w", err)
	}
	hasLatest := latest != nil && latest.Int != nil
	ix.mu.Lock()
	if hasLatest {
		ix.status.LatestFinalized = cloneBig(latest)
	}
	if c != nil {
		ix.status.CountedThroughBlock = cloneBig(c.CountedThroughBlock)
	}
	ix.mu.Unlock()

	genesis := c == nil
	var (
		after    *api.BigInt
		prevHash []byte
		count    uint64
	)
	switch {
	case genesis && !hasLatest:
		return 0, nil
	case !genesis:
		after, prevHash, count = c.CountedThroughBlock, c.RootHash, c.Count
		if !hasLatest || after.Cmp(latest.Int) > 0 {
			ix.stallAhead(ctx, c, latest)
			return 0, nil
		}
		if after.Cmp(latest.Int) == 0 {
			return 0, nil
		}
	}

	links, err := ix.store.FinalizedLinksAfter(ctx, after, latest, ix.nextPageLimit())
	if err != nil {
		return 0, fmt.Errorf("reading finalized block links: %w", err)
	}
	if len(links) == 0 {
		return 0, nil
	}

	// The links are checked before any record is read: records are counted
	// only through the last block that links, and a step whose first block
	// does not link reads none. The stall is recorded even if counting fails.
	n, stalled := 0, false
	for i, l := range links {
		certPrev, hash, reason := follows(l, genesis && i == 0, prevHash)
		if reason != "" {
			ix.stall(ctx, l.Number, reason,
				"certificatePreviousHash", hex.EncodeToString(certPrev),
				"countedBlockHash", hex.EncodeToString(prevHash))
			stalled = true
			break
		}
		prevHash = hash
		n++
	}
	if n == 0 {
		return 0, nil
	}
	linked := links[:n]
	through := linked[n-1].Number

	countAfter := after
	if genesis {
		countAfter = api.NewBigInt(new(big.Int).Sub(linked[0].Number.Int, big.NewInt(1)))
	}
	counts, err := ix.store.CountRecordsByBlockProposal(ctx, countAfter, through)
	if err != nil {
		return 0, fmt.Errorf("counting records: %w", err)
	}
	for _, l := range linked {
		count += counts[BlockProposal{Block: l.Number.String(), ProposalID: l.ProposalID}]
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
// certificate hash, or why it does not link. It also returns l's certificate
// previous hash when it could be read. first means l is the lowest finalized
// block and no counter exists yet: it must then be genesis.
func follows(l BlockLink, first bool, prevHash []byte) (prev, hash []byte, reason string) {
	prev, hash, err := inputRecordHashes(l.UnicityCertificate)
	switch {
	case err != nil:
		return nil, nil, err.Error()
	case first && len(prev) != 0:
		return prev, nil, "the lowest finalized block is not genesis: its certificate has a previous hash"
	case !first && !bytes.Equal(prev, prevHash):
		return prev, nil, "its certificate previous hash does not equal the last counted block's certificate hash"
	case l.ProposalID == "":
		// get_block_records filters on proposalId, and "" never matches the
		// absent field, so this block's records cannot be identified.
		return prev, nil, "the finalized block has no proposalId"
	}
	return prev, hash, ""
}

// nextPageLimit is the page the next step reads: one block while stalled,
// else the current page limit.
func (ix *Indexer) nextPageLimit() int {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if ix.status.StalledBefore != nil {
		return 1
	}
	return ix.pageLimit
}

// stallAhead stalls the walk on a counter ahead of the latest finalized
// block (nil when there is none). In a consistent database that cannot
// happen: the counter is read first and only ever advances to finalized
// blocks, and the latest finalized block only grows. It is left by a chain
// reset that kept the counter: the walk stays stopped before the block after
// the counter until the counter is deleted, which rebuilds it from genesis,
// or the chain passes it and the link check decides.
func (ix *Indexer) stallAhead(ctx context.Context, c *Counter, latest *api.BigInt) {
	head := "none"
	if latest != nil && latest.Int != nil {
		head = latest.String()
	}
	reason := fmt.Sprintf("counter is ahead of the latest finalized block: it counts through block %s, the latest finalized block is %s",
		c.CountedThroughBlock, head)
	next := api.NewBigInt(new(big.Int).Add(c.CountedThroughBlock.Int, big.NewInt(1)))
	ix.stall(ctx, next, reason,
		"countedThroughBlock", c.CountedThroughBlock.String(),
		"latestFinalizedBlock", head)
}

// stall marks the walk stopped before block `before` and logs why: a warning
// when it first stops there, then, while the stall persists, an error at most
// once a minute. attrs say what the walk found there.
func (ix *Indexer) stall(ctx context.Context, before *api.BigInt, reason string, attrs ...any) {
	now := ix.now()
	ix.mu.Lock()
	if ix.status.StalledBefore == nil || ix.status.StalledBefore.Cmp(before.Int) != 0 {
		ix.status.StalledBefore = cloneBig(before)
		ix.stallSince, ix.stallLoggedAt = now, time.Time{}
	}
	first := ix.stallLoggedAt.IsZero()
	logIt := first || now.Sub(ix.stallLoggedAt) >= stallLogInterval
	if logIt {
		ix.stallLoggedAt = now
	}
	stalledFor := now.Sub(ix.stallSince)
	ix.mu.Unlock()
	if !logIt {
		return
	}
	attrs = append([]any{"block", before.String(), "reason", reason}, attrs...)
	if first {
		ix.log.WarnContext(ctx, "Commitment count stalled before a block", attrs...)
		return
	}
	ix.log.ErrorContext(ctx, "Commitment count has been stalled before a block for over a minute",
		append(attrs, "stalledFor", stalledFor.Round(time.Second).String())...)
}

func cloneBig(b *api.BigInt) *api.BigInt {
	if b == nil || b.Int == nil {
		return nil
	}
	return api.NewBigInt(new(big.Int).Set(b.Int))
}
