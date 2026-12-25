package round

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/unicitynetwork/bft-go-base/types"

	"github.com/unicitynetwork/aggregator-go/internal/metrics"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/internal/smt"
	"github.com/unicitynetwork/aggregator-go/internal/storage/interfaces"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

// proposalStoreTimeout bounds the write of a proposal, which outlives its round.
const proposalStoreTimeout = 10 * time.Second

// parentBlockStorage is the block storage of a parent: a round has a proposal row until its block is finalized.
type parentBlockStorage interface {
	StoreParentProposal(ctx context.Context, block *models.Block) error
	StoreFinalizedParentBlock(ctx context.Context, block *models.Block) error
}

func (prm *ParentRoundManager) parentBlocks() (parentBlockStorage, error) {
	blocks, ok := prm.storage.BlockStorage().(parentBlockStorage)
	if !ok {
		return nil, errors.New("block storage does not support parent proposals")
	}
	return blocks, nil
}

// storeProposal stores the proposal with its shard updates. That happens before the certification
// request is sent: once the root chain has certified the proposal, only its shard updates lead to the
// certified state, also after a restart or in another node.
func (prm *ParentRoundManager) storeProposal(ctx context.Context, block *models.Block, updates map[int]*models.ShardRootUpdate) error {
	blocks, err := prm.parentBlocks()
	if err != nil {
		return err
	}
	block.Status = models.FinalityStatusProposed
	block.ShardRoots = shardRootsOf(updates)

	// A cancelled write can still take effect, then possibly over the proposal of the round that replaced
	// this one. So a write that has started is completed, and the next one waits for it.
	prm.proposalMutex.Lock()
	defer prm.proposalMutex.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	storeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), proposalStoreTimeout)
	defer cancel()
	err = blocks.StoreParentProposal(storeCtx, block)
	if errors.Is(err, interfaces.ErrDuplicateKey) {
		// The round can be finalized already, when the reply of the transaction that did it was lost and
		// the round is tried again. storeFinalizedBlock then keeps the stored block.
		finalized, getErr := prm.storage.BlockStorage().GetByNumber(storeCtx, block.Index)
		if getErr != nil {
			return fmt.Errorf("failed to get stored parent block %s: %w", block.Index.String(), getErr)
		}
		if finalized != nil && bytes.Equal(finalized.RootHash, block.RootHash) {
			return nil
		}
	}
	if err != nil {
		return fmt.Errorf("failed to store parent proposal %s: %w", block.Index.String(), err)
	}
	return nil
}

func shardRootsOf(updates map[int]*models.ShardRootUpdate) []models.ShardRoot {
	roots := make([]models.ShardRoot, 0, len(updates))
	for _, update := range updates {
		roots = append(roots, models.ShardRoot{ShardID: update.ShardID, RootHash: update.RootHash})
	}
	slices.SortFunc(roots, func(a, b models.ShardRoot) int { return a.ShardID - b.ShardID })
	return roots
}

func shardUpdatesOf(proposal *models.Block) map[int]*models.ShardRootUpdate {
	updates := make(map[int]*models.ShardRootUpdate, len(proposal.ShardRoots))
	for _, shard := range proposal.ShardRoots {
		updates[shard.ShardID] = models.NewShardRootUpdate(shard.ShardID, shard.RootHash)
	}
	return updates
}

// LoadDurableProposal returns the stored proposal of the round that is not certified yet, if there is
// one. The BFT client sends it again after a restart instead of a new one: the root chain may already
// have the first request. A proposal whose shard updates do not lead to its root is abandoned, since the
// round could not be finalized once it is certified.
func (prm *ParentRoundManager) LoadDurableProposal(ctx context.Context, blockNumber *api.BigInt) (*models.Block, bool, error) {
	block, found, err := prm.storedProposal(ctx, blockNumber)
	if err != nil || !found {
		return nil, false, err
	}
	snapshot := prm.parentSMT.CreateSnapshot()
	if !bytes.Equal(snapshot.GetRootHashRaw(), block.ProposalBaseRoot) {
		return block, true, nil // built on another state, which the BFT client handles
	}
	err = prm.addShardLeaves(snapshot, shardUpdatesOf(block))
	if root := api.HexBytes(snapshot.GetRootHashRaw()); err != nil || !bytes.Equal(root, block.RootHash) {
		prm.logger.WithContext(ctx).Error("Stored parent proposal is not used, its shard updates do not lead to its root",
			"blockNumber", blockNumber.String(),
			"rootHash", block.RootHash.String(),
			"actualRoot", root.String(),
			"error", err)
		return nil, false, prm.AbandonDurableProposal(ctx, block)
	}
	return block, true, nil
}

func (prm *ParentRoundManager) storedProposal(ctx context.Context, blockNumber *api.BigInt) (*models.Block, bool, error) {
	block, err := getBlockAnyFinalization(ctx, prm.storage, blockNumber)
	if err != nil {
		return nil, false, fmt.Errorf("failed to load parent proposal %s: %w", blockNumber.String(), err)
	}
	if block == nil || block.Finalized || block.Status != models.FinalityStatusProposed {
		return nil, false, nil
	}
	return block, true, nil
}

// AbandonDurableProposal marks the stored proposal as one that will not be certified. Another proposal
// that has taken its place, for example the one of a new leader, is left alone.
func (prm *ParentRoundManager) AbandonDurableProposal(ctx context.Context, proposal *models.Block) error {
	prm.proposalMutex.Lock()
	defer prm.proposalMutex.Unlock()
	return prm.storage.WithTransaction(ctx, func(txCtx context.Context) error {
		stored, found, err := prm.storedProposal(txCtx, proposal.Index)
		if err != nil || !found {
			return err
		}
		if stored.ReferenceTime != proposal.ReferenceTime || !bytes.Equal(stored.RootHash, proposal.RootHash) {
			return nil
		}
		updater, ok := prm.storage.BlockStorage().(blockStatusUpdater)
		if !ok {
			return errors.New("block storage does not support abandoning proposals")
		}
		return updater.SetStatus(txCtx, proposal.Index, models.FinalityStatusAbandoned)
	})
}

// FinalizesEmptyRoundsFromCertificate implements bft.EmptyRoundFinalizer.
func (prm *ParentRoundManager) FinalizesEmptyRoundsFromCertificate() bool { return true }

// FinalizeCertifiedProposal finalizes a round that was certified while this node did not hold its
// proposal, for example because it restarted before the certificate arrived. The block is rebuilt from
// the certificate, and the shard updates come from the stored proposal with the certified root. An empty
// round needs none. Without the updates behind the certified root, it reports the round as not recovered,
// and the parent is not ready.
func (prm *ParentRoundManager) FinalizeCertifiedProposal(ctx context.Context, blockNumber *api.BigInt, rootHash api.HexBytes, unicityCertificate, partitionView api.HexBytes) (bool, error) {
	committedRoot, committedNumber, err := prm.CommittedRoot(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to read committed parent state: %w", err)
	}
	if committedNumber != nil && committedNumber.Cmp(blockNumber.Int) >= 0 {
		if committedNumber.Cmp(blockNumber.Int) == 0 && !bytes.Equal(committedRoot, rootHash) {
			prm.setBehindCertified(ctx, fmt.Errorf("round %s is committed with root %s, certified root is %s",
				blockNumber.String(), api.HexBytes(committedRoot).String(), rootHash.String()))
		}
		return false, nil
	}
	stored, err := getBlockAnyFinalization(ctx, prm.storage, blockNumber)
	if err != nil {
		return false, fmt.Errorf("failed to load parent block %s: %w", blockNumber.String(), err)
	}
	var updates map[int]*models.ShardRootUpdate
	if stored != nil && !bytes.Equal(stored.RootHash, rootHash) {
		if stored.Finalized {
			return false, fmt.Errorf("stored parent block %s root %s does not match certified root %s",
				blockNumber.String(), stored.RootHash.String(), rootHash.String())
		}
		stored = nil // another proposal of the round
	}
	if stored != nil && stored.Finalized && !bytes.Equal(committedRoot, rootHash) {
		// Another node finalized the round after this one read the shard states.
		if err := prm.reconstructParentSMT(ctx); err != nil {
			return false, fmt.Errorf("failed to read the state of finalized parent block %s: %w", blockNumber.String(), err)
		}
		committedRoot, _, err = prm.CommittedRoot(ctx)
		if err != nil {
			return false, fmt.Errorf("failed to read committed parent state: %w", err)
		}
		if !bytes.Equal(committedRoot, rootHash) {
			return false, nil
		}
		prm.behindCertified.Store(false)
		return true, nil
	}
	if stored != nil {
		updates = shardUpdatesOf(stored)
	}

	snapshot := prm.parentSMT.CreateSnapshot()
	if err := prm.addShardLeaves(snapshot, updates); err != nil {
		return false, fmt.Errorf("failed to apply the shard updates of parent proposal %s: %w", blockNumber.String(), err)
	}
	if root := api.HexBytes(snapshot.GetRootHashRaw()); !bytes.Equal(root, rootHash) {
		if stored == nil {
			prm.setBehindCertified(ctx, fmt.Errorf("the shard updates of certified round %s are not stored, certified root %s, committed root %s",
				blockNumber.String(), rootHash.String(), api.HexBytes(committedRoot).String()))
			return false, nil
		}
		return false, fmt.Errorf("parent proposal %s leads to root %s from committed root %s, certified root is %s",
			blockNumber.String(), root.String(), api.HexBytes(committedRoot).String(), rootHash.String())
	}

	var uc types.UnicityCertificate
	if err := types.Cbor.Unmarshal(unicityCertificate, &uc); err != nil {
		return false, fmt.Errorf("failed to decode unicity certificate of round %s: %w", blockNumber.String(), err)
	}
	if uc.InputRecord == nil {
		return false, fmt.Errorf("unicity certificate of round %s has no input record", blockNumber.String())
	}
	block := models.NewBlock(blockNumber, prm.config.Chain.ID, 0, prm.config.Chain.Version, prm.config.Chain.ForkID,
		rootHash, api.HexBytes(uc.InputRecord.PreviousHash), unicityCertificate, uc.InputRecord.Timestamp)
	block.PartitionView = partitionView
	if err := prm.storeFinalizedBlock(ctx, block, updates); err != nil {
		return false, err
	}

	prm.commitSnapshot(snapshot)
	prm.smtBackend.SetCommittedBlockNumber(blockNumber)
	prm.behindCertified.Store(false)
	prm.roundMutex.Lock()
	if prm.currentRound != nil && prm.currentRound.Number.Cmp(blockNumber.Int) == 0 {
		prm.currentRound.Finalized = true
	}
	prm.roundMutex.Unlock()
	metrics.SetBlockHeight(blockNumber.Int)
	prm.logger.WithContext(ctx).Info("Finalized certified parent round from its certificate",
		"blockNumber", blockNumber.String(),
		"shards", len(updates))
	return true, nil
}

// storeFinalizedBlock stores a certified block and the shard states behind it in one transaction, so
// that storage never holds a root without its states. The block takes the place of its proposal.
func (prm *ParentRoundManager) storeFinalizedBlock(ctx context.Context, block *models.Block, updates map[int]*models.ShardRootUpdate) error {
	blocks, err := prm.parentBlocks()
	if err != nil {
		return err
	}
	block.Finalized = true
	block.Status = models.FinalityStatusFinalized
	block.ShardRoots = nil

	nodes := make([]*models.SmtNode, 0, len(updates))
	for _, update := range updates {
		key := binary.BigEndian.AppendUint32(nil, uint32(update.ShardID))
		nodes = append(nodes, models.NewSmtNode(api.NewHexBytes(key), update.RootHash))
	}
	err = prm.storage.WithTransaction(ctx, func(txCtx context.Context) error {
		if len(nodes) > 0 {
			if err := prm.storage.SmtStorage().UpsertBatch(txCtx, nodes); err != nil {
				return fmt.Errorf("failed to upsert shard states: %w", err)
			}
		}
		if err := blocks.StoreFinalizedParentBlock(txCtx, block); err != nil {
			return fmt.Errorf("failed to store parent block: %w", err)
		}
		return nil
	})
	if errors.Is(err, interfaces.ErrDuplicateKey) {
		// Another node finalized the round, or an earlier attempt did and its reply was lost. The same
		// root means the same shard states, so that block is kept.
		stored, getErr := prm.storage.BlockStorage().GetByNumber(ctx, block.Index)
		if getErr != nil {
			return fmt.Errorf("failed to get stored parent block %s: %w", block.Index.String(), getErr)
		}
		if stored == nil {
			return fmt.Errorf("failed to finalize parent block transaction: %w", err)
		}
		if !bytes.Equal(stored.RootHash, block.RootHash) {
			return fmt.Errorf("stored parent block %s root %s does not match certified root %s",
				block.Index.String(), stored.RootHash.String(), block.RootHash.String())
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to finalize parent block transaction: %w", err)
	}
	if len(nodes) > 0 {
		prm.logger.WithContext(ctx).Info("Updated current shard states in storage",
			"blockNumber", block.Index.String(),
			"shardCount", len(nodes),
			"shardIDs", getShardIDs(updates))
	}
	return nil
}

func (prm *ParentRoundManager) commitSnapshot(snapshot *smt.ThreadSafeSmtSnapshot) {
	prm.snapshotMutex.Lock()
	defer prm.snapshotMutex.Unlock()
	snapshot.Commit(prm.parentSMT)
}

func (prm *ParentRoundManager) addShardLeaves(snapshot *smt.ThreadSafeSmtSnapshot, updates map[int]*models.ShardRootUpdate) error {
	if len(updates) == 0 {
		return nil
	}
	leaves := make([]*smt.Leaf, 0, len(updates))
	for _, update := range updates {
		leaves = append(leaves, smt.NewLeaf(update.GetPath(), update.RootHash))
	}
	prm.snapshotMutex.Lock()
	defer prm.snapshotMutex.Unlock()
	_, err := snapshot.AddLeaves(leaves)
	return err
}
