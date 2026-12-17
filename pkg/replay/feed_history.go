package replay

import (
	"context"
	"errors"
	"fmt"

	"github.com/Overclock-Validator/mithril/pkg/feed"
	"github.com/gagliardetto/solana-go"
)

// FeedHistoryProvider backs historical FromSlot resume beyond the in-memory ring
// by replaying folded blocks from CheckpointQuerier's account history and kept
// block shreds, verifying every write against recorded history before sealing.
type FeedHistoryProvider struct {
	hub     *feed.Hub
	querier *CheckpointQuerier
}

// NewFeedHistoryProvider wraps q for durable feed resume on hub.
func NewFeedHistoryProvider(hub *feed.Hub, q *CheckpointQuerier) *FeedHistoryProvider {
	if hub == nil || q == nil {
		return nil
	}
	return &FeedHistoryProvider{hub: hub, querier: q}
}

// Range returns the inclusive replayable folded history slot bounds [first, last].
func (p *FeedHistoryProvider) Range(ctx context.Context) (firstSlot, lastSlot uint64, ok bool, err error) {
	if p == nil || p.querier == nil {
		return 0, 0, false, nil
	}
	lastSlot, ok = p.querier.FoldedThrough()
	if !ok {
		return 0, 0, false, nil
	}
	firstSlot, ok, err = p.querier.FirstHeldBlock(ctx)
	if err != nil || !ok || firstSlot > lastSlot {
		return 0, 0, false, err
	}
	return firstSlot, lastSlot, true, nil
}

// Slots returns non-skipped folded block slots in [from, to] in ascending order.
func (p *FeedHistoryProvider) Slots(ctx context.Context, from, to uint64) ([]uint64, error) {
	if p == nil || p.querier == nil {
		return nil, ErrSlotNotCheckpointed
	}
	return p.querier.FoldedBlocks(ctx, from, to)
}

// ReplayBank replays slot from persisted history/shreds under filter and
// verifies every written account against history before returning the sealed batch.
func (p *FeedHistoryProvider) ReplayBank(ctx context.Context, slot uint64, filter *feed.UnionFilter, fullTxMeta bool) (*feed.CapturedBank, error) {
	if p == nil || p.querier == nil || p.hub == nil || filter == nil {
		return nil, errors.New("feed history provider is not configured")
	}
	q := p.querier
	if err := q.readyAt(ctx, slot); err != nil {
		return nil, err
	}
	// Fast path for slot-only FromSlot resumes: no account, transaction, entry,
	// or block-meta payload is requested, so read the recorded SlotBank parent
	// directly from history without re-executing transactions or holding a
	// replay concurrency slot.
	if !filter.HasAccountInterest() && !filter.HasTxInterest() && !filter.HasEntryInterest() && !filter.HasBlockMetaInterest() {
		if store := q.DB.History(); store != nil {
			if target, err := store.BankAt(slot); err == nil {
				return &feed.CapturedBank{
					Bank:   feed.BankID{Slot: slot, Gen: 1},
					Parent: target.Parent,
					Union:  filter,
				}, nil
			}
		}
	}
	if err := q.takeTurn(ctx); err != nil {
		return nil, err
	}
	defer q.endTurn()

	if store := q.DB.History(); store != nil && storedHints.store.Load() != store {
		UseStoredReplayHints(store)
	}
	from, err := q.startFromHistory(ctx, slot, q.blockWorkers())
	if err != nil {
		return nil, err
	}
	from.block.PrivateNoBankhash = true
	if !q.NoVotePrefetch {
		if err := from.replay.tail.read(ctx, stakedVoteAccounts(from.replay.epochSchedule, slot)); err != nil {
			return nil, err
		}
	}
	feedCap := openFeedBlockCaptureWithHub(p.hub, filter, from.block.Slot, from.parent.Slot, len(from.block.Transactions), true)
	feedCap.historyMode = true
	feedCap.fullTxMeta = fullTxMeta && filter.HasTxInterest()

	histSlotCtx, err := from.replay.nextWithFeed(from.block, nil, nil, feedCap)
	if err != nil {
		return nil, err
	}
	if from.block.BlockHeight != from.target.BlockHeight {
		return nil, fmt.Errorf("%w: block height %d, recorded %d", errBlockDisagrees, from.block.BlockHeight, from.target.BlockHeight)
	}
	if _, err := q.checkWrites(ctx, from, slot); err != nil {
		return nil, err
	}
	feedCap.captureClockTime(histSlotCtx)
	cb := feedCap.seal(from.block, nil)
	if cb == nil {
		return nil, fmt.Errorf("seal history bank %d: nil capture", slot)
	}
	if cb.Incomplete {
		reason := cb.IncompleteReason
		if reason == "" {
			reason = "per-bank capture byte budget exceeded"
		}
		return nil, fmt.Errorf("replay history bank %d incomplete: %s", slot, reason)
	}
	if cb.Meta != nil && cb.Meta.Blockhash == (solana.Hash{}) {
		cb.Meta.Blockhash = solana.Hash(from.target.Blockhash)
	}
	return cb, nil
}
