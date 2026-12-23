package bft

import (
	"context"
	"fmt"
	"math/big"
	"sync"
	"time"

	"github.com/unicitynetwork/bft-go-base/types"
	"github.com/unicitynetwork/bft-go-base/types/hex"

	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/models"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
)

type BFTClientStub struct {
	logger          *logger.Logger
	roundManager    RoundManager
	nextRoundNumber *api.BigInt
	delay           time.Duration
	mu              sync.Mutex
	ctx             context.Context
	cancel          context.CancelFunc
	stopped         bool
	wg              sync.WaitGroup
	// referenceTime stands in for the seal timestamp a real BFT Core would
	// return: it advances by one per stub round, so successive rounds pin
	// distinct, increasing reference times as they do against a live core.
	referenceTime uint64
}

func NewBFTClientStub(logger *logger.Logger, roundManager RoundManager, nextRoundNumber *api.BigInt, delay time.Duration) *BFTClientStub {
	logger.Info("Using BFT Client Stub", "delay", delay.String())
	return &BFTClientStub{
		logger:          logger,
		roundManager:    roundManager,
		nextRoundNumber: nextRoundNumber,
		delay:           delay,
		referenceTime:   uint64(time.Now().Unix()),
	}
}

func (n *BFTClientStub) Start(ctx context.Context) error {
	n.logger.Info("Starting BFT Client Stub")
	// Fast rounds can put the stub clock ahead of wall time. Rebuilding
	// an uncertified proposal requires a strictly later reference time.
	var earliest uint64
	if loader, ok := n.roundManager.(DurableProposalLoader); ok {
		block, found, err := loader.LoadDurableProposal(ctx, n.nextRoundNumber)
		if err != nil {
			return fmt.Errorf("loading first stub round %s: %w", n.nextRoundNumber, err)
		}
		if found && block != nil && len(block.UnicityCertificate) == 0 {
			earliest = block.ReferenceTime + 1
		}
	}

	stubCtx, cancel := context.WithCancel(ctx)
	n.mu.Lock()
	n.ctx = stubCtx
	n.cancel = cancel
	n.stopped = false
	referenceTime := max(n.referenceTime, uint64(time.Now().Unix()), earliest)
	n.referenceTime = referenceTime
	n.mu.Unlock()
	return n.roundManager.StartNewRound(stubCtx, n.nextRoundNumber, referenceTime)
}

func (n *BFTClientStub) Stop() {
	n.logger.Info("Stopping BFT Client Stub")
	n.mu.Lock()
	n.stopped = true
	cancel := n.cancel
	n.cancel = nil
	n.ctx = nil
	n.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	n.wg.Wait()
}

func (n *BFTClientStub) WaitForInitialized(ctx context.Context) error {
	// Stub is always immediately initialized
	return nil
}

func (n *BFTClientStub) CertificationRequest(ctx context.Context, block *models.Block) error {
	// Simulate BFT certification delay
	if n.delay > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(n.delay):
		}
	}

	if len(block.UnicityCertificate) == 0 {
		// Emit a monotonic synthetic UC so child-mode freshness checks also work
		// when the parent runs against the local BFT stub.
		//
		// The certificate carries the same two timestamps a live core returns:
		// the input record records the reference time this round's leaves were
		// built under, and the seal records the time the next round will pin,
		// which is what the stub hands StartNextRoundFromPrecollector below. A
		// certificate without them leaves every consumer of this UC, a child
		// shard in particular, with no reference time at all, and the service
		// then rejects every request as not ready.
		roundNumber := block.Index.Uint64()
		uc := types.UnicityCertificate{
			InputRecord: &types.InputRecord{
				RoundNumber: roundNumber,
				Hash:        hex.Bytes(block.RootHash),
				Timestamp:   block.ReferenceTime,
			},
			UnicitySeal: &types.UnicitySeal{
				RootChainRoundNumber: roundNumber,
				Timestamp:            block.ReferenceTime + 1,
			},
		}
		ucBytes, err := types.Cbor.Marshal(uc)
		if err != nil {
			return err
		}
		block.UnicityCertificate = ucBytes
	}

	if err := n.roundManager.FinalizeBlock(ctx, block); err != nil {
		return fmt.Errorf("failed to finalize block: %w", err)
	}

	nextRoundNumber := api.NewBigInt(nil)
	nextRoundNumber.Add(block.Index.Int, big.NewInt(1))

	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return nil
	}
	nextCtx := n.ctx
	if nextCtx == nil {
		nextCtx = ctx
	}
	n.referenceTime++
	referenceTime := n.referenceTime
	n.wg.Add(1)
	n.mu.Unlock()

	go func() {
		defer n.wg.Done()
		if err := n.roundManager.StartNextRoundFromPrecollector(nextCtx, nextRoundNumber, referenceTime); err != nil {
			n.logger.Error("Failed to start next round", "error", err.Error())
		}
	}()

	return nil
}
