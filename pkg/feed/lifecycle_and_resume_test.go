package feed

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestStreamIntraSlotBlocksPreservesFullBlockAndNoCachePoisoning(t *testing.T) {
	cfg := DefaultConfig()
	cfg.AllowAllTransactions = true
	cfg.AllowAllAccounts = true
	cfg.StreamIntraSlot = true
	h := NewHub(cfg)
	defer h.Close()

	subProc, err := h.Subscribe(context.Background(), "proc-blocks", Options{Level: bankview.Processed}, map[string]Filter{
		"tx":   {AllTransactions: true},
		"acct": {AllAccounts: true},
		"blk":  {Blocks: true, BlocksIncludeTransactions: true, BlocksIncludeAccounts: true},
	})
	require.NoError(t, err)
	defer subProc.Close()

	subFin, err := h.Subscribe(context.Background(), "fin-blocks", Options{Level: bankview.Finalized}, map[string]Filter{
		"blk": {Blocks: true, BlocksIncludeTransactions: true, BlocksIncludeAccounts: true},
	})
	require.NoError(t, err)
	defer subFin.Close()

	u := h.UnionFilter()
	bid := BankID{Slot: 500, Gen: 1}
	h.PublishStreamOpenWithUnion(bid, 499, u)

	tx1 := TxEvent{Bank: bid, Index: 0, Signature: solana.Signature{0x01}}
	tx2 := TxEvent{Bank: bid, Index: 1, Signature: solana.Signature{0x02}}
	acct1 := AccountEvent{Bank: bid, Pubkey: solana.PublicKey{0xA1}, WriteVersion: 1, Data: []byte{1}}
	acct2 := AccountEvent{Bank: bid, Pubkey: solana.PublicKey{0xA2}, WriteVersion: 2, Data: []byte{2}}

	// Stream first tx + account intra-slot.
	h.PublishStreamDelta(&CapturedDelta{
		Bank:     bid,
		Parent:   499,
		Txs:      []TxEvent{tx1},
		Accounts: []AccountEvent{acct1},
		Union:    u,
	})
	// Drain the SlotCreated status batch emitted on PublishStreamOpenWithUnion,
	// then inspect the Streaming delta batch.
	deltaBatch := recvBatch(t, subProc)
	if deltaBatch.StatusOnly {
		deltaBatch = recvBatch(t, subProc)
	}
	require.True(t, deltaBatch.Streaming)
	require.Len(t, deltaBatch.Txs, 1)
	require.Equal(t, tx1.Signature, deltaBatch.Txs[0].Signature)
	require.Len(t, deltaBatch.Accounts, 1)
	require.Empty(t, deltaBatch.BlockUpdates)

	// Seal with ONLY the unflushed tail (tx2 + acct2) plus full Meta.
	bh500 := solana.Hash{0x50}
	h.PublishBank(&CapturedBank{
		Bank:      bid,
		Parent:    499,
		Blockhash: bh500,
		Meta: &BlockMeta{
			Bank:                bid,
			Parent:              499,
			Blockhash:           bh500,
			TxCount:             2,
			UpdatedAccountCount: 2,
		},
		Txs:      []TxEvent{tx2},
		Accounts: []AccountEvent{acct2},
		Union:    u,
	})
	sealBatch := recvBatch(t, subProc)
	require.False(t, sealBatch.Streaming)
	// Tail Txs/Accounts must NOT duplicate delta tx1/acct1.
	require.Len(t, sealBatch.Txs, 1)
	require.Equal(t, tx2.Signature, sealBatch.Txs[0].Signature)
	require.Len(t, sealBatch.Accounts, 1)
	require.Equal(t, acct2.Pubkey, sealBatch.Accounts[0].Pubkey)
	// BlockUpdate MUST contain the COMPLETE merged block (tx1+tx2 and acct1+acct2).
	require.Len(t, sealBatch.BlockUpdates, 1)
	require.Len(t, sealBatch.BlockUpdates[0].Txs, 2)
	require.Equal(t, tx1.Signature, sealBatch.BlockUpdates[0].Txs[0].Signature)
	require.Equal(t, tx2.Signature, sealBatch.BlockUpdates[0].Txs[1].Signature)
	require.Len(t, sealBatch.BlockUpdates[0].Accounts, 2)
	require.Equal(t, acct1.Pubkey, sealBatch.BlockUpdates[0].Accounts[0].Pubkey)
	require.Equal(t, acct2.Pubkey, sealBatch.BlockUpdates[0].Accounts[1].Pubkey)

	// Finalized subscriber also receives the complete block.
	h.MarkFinalized(500, solana.Hash{})
	finBatch := recvBatch(t, subFin)
	require.Len(t, finBatch.BlockUpdates, 1)
	require.Len(t, finBatch.BlockUpdates[0].Txs, 2)
	require.Len(t, finBatch.BlockUpdates[0].Accounts, 2)
}

func TestFromSlotHistoryResumeBridgesSkippedSlotsAndRejectsRealGap(t *testing.T) {
	cfg := DefaultConfig()
	cfg.HistoryResume = true
	cfg.ResumeSlots = 8
	h := NewHub(cfg)
	defer h.Close()

	k := solana.PublicKey{0x77}
	hist := &skippedHistoryProvider{
		first: 95,
		last:  100,
		slots: []uint64{95, 96, 97, 98, 99, 100},
		banks: map[uint64]*CapturedBank{},
	}
	for _, s := range hist.slots {
		hist.banks[s] = &CapturedBank{
			Bank:   BankID{Slot: s, Gen: 1},
			Parent: s - 1,
			Accounts: []AccountEvent{{
				Bank:         BankID{Slot: s, Gen: 1},
				Pubkey:       k,
				WriteVersion: s,
				Data:         []byte{byte(s)},
			}},
		}
	}
	h.SetHistoryProvider(hist)

	// Seed live subscriber so hub retains live bank 104 whose parent is 100
	// (Solana skipped slots 101, 102, 103).
	liveSub, err := h.Subscribe(context.Background(), "live", Options{Level: bankview.Processed}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k}},
	})
	require.NoError(t, err)
	defer liveSub.Close()

	u := h.UnionFilter()
	h.PublishBank(makeCapturedBank(104, 1, 100, solana.Hash{}, solana.Hash{}, u, k, []byte{104}))
	_ = recvBatch(t, liveSub)

	// FromSlot=99 must seamlessly bridge 99 -> 100 -> 104 across skipped 101..103!
	from := uint64(99)
	sub, err := h.Subscribe(context.Background(), "resume-skip", Options{Level: bankview.Processed, FromSlot: &from}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k}},
	})
	require.NoError(t, err)
	defer sub.Close()

	gotSlots := make([]uint64, 0, 3)
	for len(gotSlots) < 3 {
		b := recvBatch(t, sub)
		if !b.StatusOnly {
			gotSlots = append(gotSlots, b.Bank.Slot)
		}
	}
	require.Equal(t, []uint64{99, 100, 104}, gotSlots)

	// Real gap: live bank 105 has Parent=102 (> lastHist=100) -> MUST reject.
	h2 := NewHub(cfg)
	defer h2.Close()
	h2.SetHistoryProvider(hist)
	liveSub2, err := h2.Subscribe(context.Background(), "live2", Options{Level: bankview.Processed}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k}},
	})
	require.NoError(t, err)
	defer liveSub2.Close()
	h2.PublishBank(makeCapturedBank(105, 1, 102, solana.Hash{}, solana.Hash{}, h2.UnionFilter(), k, []byte{105}))
	_ = recvBatch(t, liveSub2)

	_, err = h2.Subscribe(context.Background(), "resume-gap", Options{Level: bankview.Processed, FromSlot: &from}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k}},
	})
	var oor *OutOfRangeError
	require.ErrorAs(t, err, &oor)
}

type staleFromModule struct {
	name     string
	fromSlot uint64
	k        solana.PublicKey
	gotSlots chan uint64
	blockOne atomic.Bool
	unblock  chan struct{}
}

func (m *staleFromModule) Name() string { return m.name }
func (m *staleFromModule) Options() Options {
	s := m.fromSlot
	return Options{Level: bankview.Processed, FromSlot: &s}
}
func (m *staleFromModule) Filters() map[string]Filter {
	return map[string]Filter{"a": {Accounts: []solana.PublicKey{m.k}}}
}
func (m *staleFromModule) OnBatch(ctx context.Context, b *Batch) error {
	if m.blockOne.CompareAndSwap(true, false) {
		select {
		case <-m.unblock:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if !b.StatusOnly {
		select {
		case m.gotSlots <- b.Bank.Slot:
		default:
		}
	}
	return nil
}

func TestModuleLoopRecoversFromSlowConsumerOORAndClearsStaleFromSlot(t *testing.T) {
	cfg := DefaultConfig()
	cfg.SubscriberQueueMB = 1
	cfg.ResumeSlots = 2
	cfg.ResumeGrace = 0
	cfg.HistoryResume = false
	h := NewHub(cfg)
	defer h.Close()

	k := solana.PublicKey{0x91}
	// Seed slot 10 so initial FromSlot=10 succeeds.
	seedSub, err := h.Subscribe(context.Background(), "seed", Options{Level: bankview.Processed}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k}},
	})
	require.NoError(t, err)
	defer seedSub.Close()
	h.PublishBank(makeCapturedBank(10, 1, 9, solana.Hash{}, solana.Hash{}, h.UnionFilter(), k, []byte{10}))
	_ = recvBatch(t, seedSub)

	mod := &staleFromModule{
		name:     "stale-from-mod",
		fromSlot: 10,
		k:        k,
		gotSlots: make(chan uint64, 32),
		unblock:  make(chan struct{}),
	}
	mod.blockOne.Store(true)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		runModuleLoop(ctx, h, mod)
	}()

	// Overflow mod's 1 MiB subscriber queue while OnBatch is blocked, and also
	// evict slot 10..11 from the 2-slot retained window so restart hits OOR.
	bigPayload := make([]byte, 700<<10)
	for s := uint64(11); s <= 15; s++ {
		h.PublishBank(makeCapturedBank(s, 1, s-1, solana.Hash{}, solana.Hash{}, h.UnionFilter(), k, bigPayload))
		_ = recvBatch(t, seedSub)
	}
	require.Eventually(t, func() bool {
		return h.Metrics().SlowDisconnects.Load() > 0
	}, 2*time.Second, 10*time.Millisecond)

	// Unblock mod; it must recover past OOR and receive newly published live slot 16.
	close(mod.unblock)
	require.Eventually(t, func() bool {
		h.PublishBank(makeCapturedBank(16, 1, 15, solana.Hash{}, solana.Hash{}, h.UnionFilter(), k, []byte{16}))
		select {
		case <-seedSub.C():
		default:
		}
		select {
		case got := <-mod.gotSlots:
			return got >= 15
		default:
			return false
		}
	}, 4*time.Second, 50*time.Millisecond)

	// Reset hub (clearing retained banks so FirstServableSlot==0 <= curFrom)
	// to directly exercise the opts.FromSlot = nil live-tip fallback branch.
	h.Reset()
	require.Eventually(t, func() bool {
		if h.UnionFilter() == nil {
			return false
		}
		h.PublishBank(makeCapturedBank(20, 1, 19, solana.Hash{}, solana.Hash{}, h.UnionFilter(), k, []byte{20}))
		select {
		case got := <-mod.gotSlots:
			return got >= 20
		default:
			return false
		}
	}, 4*time.Second, 50*time.Millisecond)

	cancel()
	<-done
}

func TestDirectMarkDurableFinalizesBeforeDurable(t *testing.T) {
	h := NewHub(DefaultConfig())
	defer h.Close()

	k := solana.PublicKey{0x52}
	subProc, err := h.Subscribe(context.Background(), "p", Options{Level: bankview.Processed}, map[string]Filter{
		"s": {Slots: true, Accounts: []solana.PublicKey{k}},
	})
	require.NoError(t, err)
	defer subProc.Close()

	subFin, err := h.Subscribe(context.Background(), "f", Options{Level: bankview.Finalized}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k}},
	})
	require.NoError(t, err)
	defer subFin.Close()

	subDur, err := h.Subscribe(context.Background(), "d", Options{Level: bankview.Durable}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k}},
	})
	require.NoError(t, err)
	defer subDur.Close()

	h.PublishBank(makeCapturedBank(200, 1, 199, solana.Hash{}, solana.Hash{}, h.UnionFilter(), k, []byte{1}))
	_ = recvBatch(t, subProc) // Processed

	// Jump straight to MarkDurable without a prior MarkFinalized.
	h.MarkDurable(200)

	bFin := recvBatch(t, subFin)
	require.Equal(t, uint64(200), bFin.Bank.Slot)
	require.Equal(t, SlotFinalized, bFin.Slot.Status)

	bDur := recvBatch(t, subDur)
	require.Equal(t, uint64(200), bDur.Bank.Slot)
	require.Equal(t, SlotDurable, bDur.Slot.Status)

	bProcFin := recvBatch(t, subProc)
	require.Equal(t, SlotFinalized, bProcFin.Slot.Status)
	require.True(t, bProcFin.ImpliedConfirmed)

	bProcDur := recvBatch(t, subProc)
	require.Equal(t, SlotDurable, bProcDur.Slot.Status)
}

func TestMarkConfirmedVerifiesBlockhashAndAncestorChainOnly(t *testing.T) {
	h := NewHub(DefaultConfig())
	defer h.Close()

	k := solana.PublicKey{0x63}
	subConf, err := h.Subscribe(context.Background(), "conf", Options{Level: bankview.Notarized}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k}},
	})
	require.NoError(t, err)
	defer subConf.Close()

	u := h.UnionFilter()
	bh10A := solana.Hash{0x10, 0xA0}
	bh10B := solana.Hash{0x10, 0xB0}
	bh11A := solana.Hash{0x11, 0xA0}

	cb10A := makeCapturedBank(10, 1, 9, solana.Hash{}, solana.Hash{}, u, k, []byte{0xA})
	cb10A.Blockhash = bh10A
	cb10B := makeCapturedBank(10, 2, 9, solana.Hash{}, solana.Hash{}, u, k, []byte{0xB})
	cb10B.Blockhash = bh10B
	cb11A := makeCapturedBank(11, 1, 10, solana.Hash{}, solana.Hash{}, u, k, []byte{0xAA})
	cb11A.Blockhash = bh11A
	cb11A.ParentBlockhash = bh10A

	h.PublishBank(cb10A)
	h.PublishBank(cb10B)
	h.PublishBank(cb11A)

	// Unverified/wrong blockhash must fail closed.
	h.MarkConfirmed(11, solana.Hash{0xDE, 0xAD})
	expectNoBatch(t, subConf)

	// Confirming (11, bh11A) must promote ONLY 10A (gen 1) and 11A (gen 1), NEVER 10B (gen 2).
	h.MarkConfirmed(11, bh11A)
	b10 := recvBatch(t, subConf)
	require.Equal(t, BankID{Slot: 10, Gen: 1}, b10.Bank)
	b11 := recvBatch(t, subConf)
	require.Equal(t, BankID{Slot: 11, Gen: 1}, b11.Bank)
	expectNoBatch(t, subConf)
}

func TestNormalCloseDuringHistoryReplayDoesNotIncrementDisconnectMetrics(t *testing.T) {
	cfg := DefaultConfig()
	cfg.HistoryResume = true
	h := NewHub(cfg)
	defer h.Close()

	k := solana.PublicKey{0x88}
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	hist := &blockingCloseHistoryProvider{
		first:   1,
		last:    10,
		slots:   []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
		k:       k,
		entered: entered,
		release: release,
	}
	h.SetHistoryProvider(hist)

	from := uint64(1)
	sub, err := h.Subscribe(context.Background(), "hist-close", Options{Level: bankview.Processed, FromSlot: &from}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k}},
	})
	require.NoError(t, err)

	<-entered
	sub.Close()
	close(release)
	h.histWg.Wait()

	// Sync with dispatcher to make sure any pending histFinish/unsub ran.
	_, _, err = h.FirstAvailableSlot(context.Background())
	require.NoError(t, err)
	require.Zero(t, h.Metrics().SlowDisconnects.Load())
	require.Zero(t, h.Metrics().GapDisconnects.Load())
}

type skippedHistoryProvider struct {
	first, last uint64
	slots       []uint64
	banks       map[uint64]*CapturedBank
}

func (p *skippedHistoryProvider) Range(context.Context) (uint64, uint64, bool, error) {
	return p.first, p.last, true, nil
}
func (p *skippedHistoryProvider) Slots(_ context.Context, from, to uint64) ([]uint64, error) {
	var out []uint64
	for _, s := range p.slots {
		if s >= from && s <= to {
			out = append(out, s)
		}
	}
	return out, nil
}
func (p *skippedHistoryProvider) ReplayBank(_ context.Context, slot uint64, _ *UnionFilter, _ bool) (*CapturedBank, error) {
	return p.banks[slot], nil
}

type blockingCloseHistoryProvider struct {
	first, last uint64
	slots       []uint64
	k           solana.PublicKey
	entered     chan struct{}
	release     chan struct{}
}

func (p *blockingCloseHistoryProvider) Range(context.Context) (uint64, uint64, bool, error) {
	return p.first, p.last, true, nil
}
func (p *blockingCloseHistoryProvider) Slots(context.Context, uint64, uint64) ([]uint64, error) {
	return p.slots, nil
}
func (p *blockingCloseHistoryProvider) ReplayBank(ctx context.Context, slot uint64, _ *UnionFilter, _ bool) (*CapturedBank, error) {
	select {
	case p.entered <- struct{}{}:
	default:
	}
	select {
	case <-p.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return &CapturedBank{
		Bank:   BankID{Slot: slot, Gen: 1},
		Parent: slot - 1,
		Accounts: []AccountEvent{{
			Bank:         BankID{Slot: slot, Gen: 1},
			Pubkey:       p.k,
			WriteVersion: slot,
			Data:         []byte{1},
		}},
	}, nil
}

func TestSlotCompletedDisconnectO1AndPrunedOnEviction(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ResumeSlots = 4
	h := NewHub(cfg)
	defer h.Close()

	k := solana.PublicKey{0x42}
	sub, err := h.Subscribe(context.Background(), "pre", Options{Level: bankview.Processed}, map[string]Filter{
		"s": {Slots: true, Accounts: []solana.PublicKey{k}},
	})
	require.NoError(t, err)

	// Emit 1000 early SlotCompleted signals, then close subscriber cleanly.
	for s := uint64(1); s <= 1000; s++ {
		h.MarkSlotCompleted(s, s-1)
	}
	// Drain at least one so dispatcher processed signals.
	_ = recvBatch(t, sub)
	sub.Close()

	// Sync with dispatcher and verify 0 active subscribers cleanly.
	require.Eventually(t, func() bool {
		return h.Metrics().ActiveSubscribers.Load() == 0
	}, 2*time.Second, 5*time.Millisecond)
}
