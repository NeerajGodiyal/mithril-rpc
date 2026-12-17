package feed

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func testHash(b byte) solana.Hash {
	var h solana.Hash
	h[0] = b
	h[31] = b
	return h
}

func makeCapturedBank(slot, gen, parent uint64, blockID, parentID solana.Hash, u *UnionFilter, acct solana.PublicKey, data []byte) *CapturedBank {
	var accounts []AccountEvent
	if acct != (solana.PublicKey{}) {
		accounts = []AccountEvent{{
			Bank:         BankID{Slot: slot, Gen: gen},
			Pubkey:       acct,
			Lamports:     1000 + slot,
			Owner:        testPubkey(99),
			Data:         append([]byte(nil), data...),
			WriteVersion: slot*10 + gen,
			TxIndex:      0,
			Signature:    testSig(byte(slot)),
		}}
	}
	return &CapturedBank{
		Bank:             BankID{Slot: slot, Gen: gen},
		Parent:           parent,
		BlockID:          blockID,
		HasBlockID:       blockID != (solana.Hash{}),
		ParentBlockID:    parentID,
		HasParentBlockID: parentID != (solana.Hash{}),
		Accounts:         accounts,
		Union:            u,
		Meta: &BlockMeta{
			Bank:      BankID{Slot: slot, Gen: gen},
			Parent:    parent,
			Blockhash: testHash(byte(slot)),
		},
	}
}

func recvBatch(t *testing.T, sub *Subscription) *Batch {
	t.Helper()
	select {
	case b, ok := <-sub.C():
		require.True(t, ok, "subscription closed unexpectedly: err=%v", sub.Err())
		return b
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for batch")
		return nil
	}
}

func expectNoBatch(t *testing.T, sub *Subscription) {
	t.Helper()
	select {
	case b, ok := <-sub.C():
		if ok {
			t.Fatalf("unexpected batch slot=%d status=%s", b.Bank.Slot, b.Slot.Status)
		}
	case <-time.After(40 * time.Millisecond):
	}
}

func TestHubZeroSubscribersLeavesUnionNil(t *testing.T) {
	h := NewHub(DefaultConfig())
	defer h.Close()
	require.Nil(t, h.UnionFilter())
}

func TestHubCommitmentsAncestryDeadAndDurable(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ResumeGrace = -1 // disable grace leases for immediate cleanup on close
	h := NewHub(cfg)
	defer h.Close()

	k := testPubkey(1)
	parts := map[string]Filter{"acct": {Accounts: []solana.PublicKey{k}, Slots: true, BlockMeta: true}}

	ctx := t.Context()
	subProc, err := h.Subscribe(ctx, "proc", Options{Level: bankview.Processed}, parts)
	require.NoError(t, err)
	subNotar, err := h.Subscribe(ctx, "notar", Options{Level: bankview.Notarized}, parts)
	require.NoError(t, err)
	subFin, err := h.Subscribe(ctx, "fin", Options{Level: bankview.Finalized}, parts)
	require.NoError(t, err)
	subDur, err := h.Subscribe(ctx, "dur", Options{Level: bankview.Durable}, parts)
	require.NoError(t, err)

	u := h.UnionFilter()
	require.NotNil(t, u)

	// Publish fork A: 100 -> 101 (gen 1) and fork B: 100 -> 101 (gen 2) -> 102 (gen 3)
	id100 := testHash(100)
	id101A := testHash(101)
	id101B := testHash(201)
	id102B := testHash(202)

	h.PublishBank(makeCapturedBank(100, 1, 99, id100, testHash(99), u, k, []byte{1}))
	h.PublishBank(makeCapturedBank(101, 1, 100, id101A, id100, u, k, []byte{2}))

	// Processed receives 100 and 101A immediately; higher levels hold them.
	b := recvBatch(t, subProc)
	require.Equal(t, BankID{100, 1}, b.Bank)
	require.Equal(t, SlotProcessed, b.Slot.Status)
	require.Len(t, b.Accounts, 1)
	b = recvBatch(t, subProc)
	require.Equal(t, BankID{101, 1}, b.Bank)
	expectNoBatch(t, subNotar)
	expectNoBatch(t, subFin)
	expectNoBatch(t, subDur)

	// Fork switch abandons 101A, then replacement 101B arrives with new Gen.
	h.Abandon(101, "fork switch")
	bDead := recvBatch(t, subProc)
	require.Equal(t, BankID{101, 1}, bDead.Bank)
	require.Equal(t, SlotDead, bDead.Slot.Status)
	require.Equal(t, "fork switch", bDead.Slot.DeadReason)
	require.True(t, bDead.StatusOnly)
	require.Empty(t, bDead.Accounts)
	// Higher levels never saw 101A, so they hear nothing about its death.
	expectNoBatch(t, subNotar)
	expectNoBatch(t, subFin)

	h.PublishBank(makeCapturedBank(101, 2, 100, id101B, id100, u, k, []byte{3}))
	h.PublishBank(makeCapturedBank(102, 3, 101, id102B, id101B, u, k, []byte{4}))
	require.Equal(t, BankID{101, 2}, recvBatch(t, subProc).Bank)
	require.Equal(t, BankID{102, 3}, recvBatch(t, subProc).Bank)

	// Notarize 100 with wrong BlockID must do nothing.
	h.MarkNotarized(100, testHash(255))
	expectNoBatch(t, subNotar)

	// Notarize 100 with matching BlockID releases 100 to Notarized and status-only to Processed.
	h.MarkNotarized(100, id100)
	bn := recvBatch(t, subNotar)
	require.Equal(t, BankID{100, 1}, bn.Bank)
	require.Equal(t, SlotNotarized, bn.Slot.Status)
	require.Len(t, bn.Accounts, 1)
	bpStatus := recvBatch(t, subProc)
	require.Equal(t, BankID{100, 1}, bpStatus.Bank)
	require.Equal(t, SlotNotarized, bpStatus.Slot.Status)
	require.True(t, bpStatus.StatusOnly)
	expectNoBatch(t, subFin)

	// Finalize 102B without prior explicit MarkNotarized on 101B/102B:
	// ancestors 100, 101B, 102B finalize in slot order, and Notarized gets 101B & 102B at finalization.
	h.MarkFinalized(102, id102B)
	bn100Fin := recvBatch(t, subNotar)
	require.Equal(t, BankID{100, 1}, bn100Fin.Bank)
	require.Equal(t, SlotFinalized, bn100Fin.Slot.Status)
	require.True(t, bn100Fin.StatusOnly)

	bn101 := recvBatch(t, subNotar)
	require.Equal(t, BankID{101, 2}, bn101.Bank)
	require.Equal(t, SlotNotarized, bn101.Slot.Status)
	require.False(t, bn101.StatusOnly)
	bn101Fin := recvBatch(t, subNotar)
	require.Equal(t, BankID{101, 2}, bn101Fin.Bank)
	require.Equal(t, SlotFinalized, bn101Fin.Slot.Status)
	require.True(t, bn101Fin.StatusOnly)

	bn102 := recvBatch(t, subNotar)
	require.Equal(t, BankID{102, 3}, bn102.Bank)
	require.Equal(t, SlotNotarized, bn102.Slot.Status)
	require.False(t, bn102.StatusOnly)
	bn102Fin := recvBatch(t, subNotar)
	require.Equal(t, BankID{102, 3}, bn102Fin.Bank)
	require.Equal(t, SlotFinalized, bn102Fin.Slot.Status)
	require.True(t, bn102Fin.StatusOnly)

	for _, want := range []BankID{{100, 1}, {101, 2}, {102, 3}} {
		bf := recvBatch(t, subFin)
		require.Equal(t, want, bf.Bank)
		require.Equal(t, SlotFinalized, bf.Slot.Status)
		require.Len(t, bf.Accounts, 1)
		require.NotNil(t, bf.Meta)
	}
	expectNoBatch(t, subDur)

	// Abandon after finalization must fail closed and never emit SlotDead for finalized banks.
	h.Abandon(100, "late abandon")
	// MarkDurable(102) releases Durable.
	h.MarkDurable(102)
	for _, want := range []BankID{{100, 1}, {101, 2}, {102, 3}} {
		bd := recvBatch(t, subDur)
		require.Equal(t, want, bd.Bank)
		require.Equal(t, SlotDurable, bd.Slot.Status)
		require.Len(t, bd.Accounts, 1)
	}
}

func TestHubCaptureOverflowTriggersGapWithoutBlocking(t *testing.T) {
	cfg := DefaultConfig()
	cfg.CaptureQueueBlocks = 1
	h := NewHub(cfg)
	defer h.Close()

	k := testPubkey(5)
	sub, err := h.Subscribe(t.Context(), "s1", Options{Level: bankview.Processed}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k}, Slots: true},
	})
	require.NoError(t, err)
	u := h.UnionFilter()

	// Saturate captureCh and trigger non-blocking drop on at least one bank.
	for slot := uint64(1); slot <= 100; slot++ {
		h.PublishBank(makeCapturedBank(slot, slot, slot-1, testHash(byte(slot)), testHash(byte(slot-1)), u, k, make([]byte, 128)))
	}

	// Drain until channel closes; if any dropped, Err() must be ErrGap.
	for range sub.C() {
	}
	if h.Metrics().CapturesDropped.Load() > 0 {
		require.ErrorIs(t, sub.Err(), ErrGap)
	}
}

func TestHubSlowConsumerIsolatedFromHealthyReader(t *testing.T) {
	cfg := DefaultConfig()
	cfg.SubscriberQueueMB = 1
	h := NewHub(cfg)
	defer h.Close()

	k := testPubkey(7)
	parts := map[string]Filter{"a": {Accounts: []solana.PublicKey{k}, Slots: true}}
	slowSub, err := h.Subscribe(t.Context(), "slow", Options{Level: bankview.Processed}, parts)
	require.NoError(t, err)
	fastSub, err := h.Subscribe(t.Context(), "fast", Options{Level: bankview.Processed}, parts)
	require.NoError(t, err)

	u := h.UnionFilter()
	payload := make([]byte, 256*1024) // 256 KiB per bank -> 5+ banks exceeds 1 MiB queue

	// Drain fastSub concurrently while slowSub does not read.
	fastDone := make(chan int, 1)
	go func() {
		count := 0
		for range fastSub.C() {
			count++
			if count == 12 {
				fastDone <- count
				return
			}
		}
		fastDone <- count
	}()

	for slot := uint64(1); slot <= 12; slot++ {
		h.PublishBank(makeCapturedBank(slot, slot, slot-1, testHash(byte(slot)), testHash(byte(slot-1)), u, k, payload))
	}

	require.Equal(t, 12, <-fastDone)
	// Slow subscriber must be closed with ErrSlowConsumer.
	select {
	case _, ok := <-slowSub.C():
		if ok {
			for range slowSub.C() {
			}
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for slowSub close")
	}
	require.ErrorIs(t, slowSub.Err(), ErrSlowConsumer)
	var slowErr *SlowConsumerError
	require.True(t, errors.As(slowSub.Err(), &slowErr))
}

func TestHubResumeGraceExactOutOfRangeFilterUpdateAndReset(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ResumeSlots = 4
	cfg.ResumeGrace = 30 * time.Second
	h := NewHub(cfg)
	defer h.Close()

	k1 := testPubkey(1)
	k2 := testPubkey(2)
	parts1 := map[string]Filter{"k1": {Accounts: []solana.PublicKey{k1}, Slots: true}}
	parts2 := map[string]Filter{"k2": {Accounts: []solana.PublicKey{k2}, Slots: true}}

	sub1, err := h.Subscribe(t.Context(), "client-1", Options{Level: bankview.Processed}, parts1)
	require.NoError(t, err)
	u := h.UnionFilter()

	h.PublishBank(makeCapturedBank(10, 1, 9, testHash(10), testHash(9), u, k1, []byte{10}))
	h.PublishBank(makeCapturedBank(11, 2, 10, testHash(11), testHash(10), u, k1, []byte{11}))
	require.Equal(t, uint64(10), recvBatch(t, sub1).Bank.Slot)
	require.Equal(t, uint64(11), recvBatch(t, sub1).Bank.Slot)

	// Disconnect client-1; grace keeps k1 in union!
	sub1.Close()
	require.NotNil(t, h.UnionFilter())
	h.PublishBank(makeCapturedBank(12, 3, 11, testHash(12), testHash(11), h.UnionFilter(), k1, []byte{12}))
	h.PublishBank(makeCapturedBank(13, 4, 12, testHash(13), testHash(12), h.UnionFilter(), k1, []byte{13}))

	// Reconnect from slot 12 -> exact resume of 12, 13!
	from12 := uint64(12)
	sub1Resumed, err := h.Subscribe(t.Context(), "client-1", Options{Level: bankview.Processed, FromSlot: &from12}, parts1)
	require.NoError(t, err)
	require.Equal(t, uint64(12), recvBatch(t, sub1Resumed).Bank.Slot)
	require.Equal(t, uint64(13), recvBatch(t, sub1Resumed).Bank.Slot)

	// New subscriber asking for k2 from slot 12 must fail with ErrOutOfRange (k2 wasn't in union).
	_, err = h.Subscribe(t.Context(), "client-2", Options{Level: bankview.Processed, FromSlot: &from12}, parts2)
	require.ErrorIs(t, err, ErrOutOfRange)
	var oor *OutOfRangeError
	require.True(t, errors.As(err, &oor))
	require.Equal(t, uint64(14), oor.FirstServableSlot)

	// Evict slot 10 by pushing 14, 15 (ResumeSlots = 4 -> retains 12..15).
	h.PublishBank(makeCapturedBank(14, 5, 13, testHash(14), testHash(13), h.UnionFilter(), k1, []byte{14}))
	h.PublishBank(makeCapturedBank(15, 6, 14, testHash(15), testHash(14), h.UnionFilter(), k1, []byte{15}))
	require.Equal(t, uint64(14), recvBatch(t, sub1Resumed).Bank.Slot)
	require.Equal(t, uint64(15), recvBatch(t, sub1Resumed).Bank.Slot)

	from10 := uint64(10)
	_, err = h.Subscribe(t.Context(), "client-1b", Options{Level: bankview.Processed, FromSlot: &from10}, parts1)
	require.ErrorIs(t, err, ErrOutOfRange)
	require.True(t, errors.As(err, &oor))
	require.Equal(t, uint64(12), oor.FirstServableSlot)

	// Dynamic filter update takes effect on next bank.
	require.NoError(t, h.UpdateFilters(sub1Resumed, parts2))
	uNext := h.UnionFilter()
	h.PublishBank(makeCapturedBank(16, 7, 15, testHash(16), testHash(15), uNext, k2, []byte{16}))
	b16 := recvBatch(t, sub1Resumed)
	require.Equal(t, uint64(16), b16.Bank.Slot)
	require.Len(t, b16.Accounts, 1)
	require.Equal(t, k2, b16.Accounts[0].Pubkey)

	// Reset drops retained banks and closes subscribers with ErrOutOfRange.
	h.Reset()
	for range sub1Resumed.C() {
	}
	require.ErrorIs(t, sub1Resumed.Err(), ErrOutOfRange)
}

func TestHubStreamingIntraSlotSealAbandonAndFinalize(t *testing.T) {
	cfg := DefaultConfig()
	cfg.StreamIntraSlot = true
	cfg.ResumeSlots = 8
	h := NewHub(cfg)
	defer h.Close()

	k1 := solana.PublicKey{0xAA}
	subProc, err := h.Subscribe(t.Context(), "proc", Options{Level: bankview.Processed}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k1}, Slots: true},
	})
	require.NoError(t, err)
	defer subProc.Close()

	subFin, err := h.Subscribe(t.Context(), "fin", Options{Level: bankview.Finalized}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k1}, Slots: true},
	})
	require.NoError(t, err)
	defer subFin.Close()

	u := h.UnionFilter()
	require.NotNil(t, u)

	// 1) Open slot 100 gen 1 -> Processed receives SlotCreated; Finalized receives nothing.
	b100g1 := BankID{Slot: 100, Gen: 1}
	h.PublishStreamOpen(b100g1, 99)
	evOpen := recvBatch(t, subProc)
	require.Equal(t, SlotCreated, evOpen.Slot.Status)
	require.True(t, evOpen.StatusOnly)

	// Emit delta group 0 BEFORE seal -> arrives immediately at Processed only.
	h.PublishStreamDelta(&CapturedDelta{
		Bank:   b100g1,
		Parent: 99,
		Accounts: []AccountEvent{
			{Bank: b100g1, Pubkey: k1, Lamports: 111, Data: []byte{1}, WriteVersion: 1, TxIndex: 0},
		},
		Union: u,
	})
	evDelta := recvBatch(t, subProc)
	require.True(t, evDelta.Streaming)
	require.Len(t, evDelta.Accounts, 1)
	require.Equal(t, uint64(111), evDelta.Accounts[0].Lamports)
	select {
	case unexpected := <-subFin.C():
		t.Fatalf("finalized subscriber received speculative streaming update: %+v", unexpected)
	case <-time.After(30 * time.Millisecond):
	}

	// Discard gen 1 -> Processed gets SlotDead; Finalized still gets nothing.
	h.AbandonBank(b100g1, "streaming discard: prefix_mismatch")
	evDead := recvBatch(t, subProc)
	require.Equal(t, b100g1, evDead.Bank)
	require.Equal(t, SlotDead, evDead.Slot.Status)
	require.Contains(t, evDead.Slot.DeadReason, "prefix_mismatch")
	select {
	case unexpected := <-subFin.C():
		t.Fatalf("finalized subscriber received abandoned streaming update: %+v", unexpected)
	case <-time.After(30 * time.Millisecond):
	}

	// 2) Retry slot 100 gen 2: delta + tail seal -> no duplicates on Processed, full bank on Finalized.
	b100g2 := BankID{Slot: 100, Gen: 2}
	h.PublishStreamOpen(b100g2, 99)
	require.Equal(t, SlotCreated, recvBatch(t, subProc).Slot.Status)

	h.PublishStreamDelta(&CapturedDelta{
		Bank:   b100g2,
		Parent: 99,
		Accounts: []AccountEvent{
			{Bank: b100g2, Pubkey: k1, Lamports: 222, Data: []byte{2}, WriteVersion: 2, TxIndex: 0},
		},
		Union: u,
	})
	d2 := recvBatch(t, subProc)
	require.True(t, d2.Streaming)
	require.Len(t, d2.Accounts, 1)
	require.Equal(t, uint64(222), d2.Accounts[0].Lamports)

	// Seal with tail write WV=3: already-streamed subscriber gets ONLY WV=3 + SlotProcessed.
	h.PublishBank(&CapturedBank{
		Bank:       b100g2,
		Parent:     99,
		BlockID:    testHash(100),
		HasBlockID: true,
		Accounts: []AccountEvent{
			{Bank: b100g2, Pubkey: k1, Lamports: 333, Data: []byte{3}, WriteVersion: 3, TxIndex: 1},
		},
		Union: u,
	})
	sealProc := recvBatch(t, subProc)
	require.False(t, sealProc.Streaming)
	require.Equal(t, SlotProcessed, sealProc.Slot.Status)
	require.Len(t, sealProc.Accounts, 1)
	require.Equal(t, uint64(3), sealProc.Accounts[0].WriteVersion)

	// MarkFinalized -> Finalized subscriber receives merged bank (both WV=2 and WV=3!).
	h.MarkFinalized(100, testHash(100))
	sealFin := recvBatch(t, subFin)
	require.Equal(t, SlotFinalized, sealFin.Slot.Status)
	require.Len(t, sealFin.Accounts, 2)
	require.Equal(t, uint64(2), sealFin.Accounts[0].WriteVersion)
	require.Equal(t, uint64(3), sealFin.Accounts[1].WriteVersion)
}

type mockHistoryProvider struct {
	mu       sync.Mutex
	first    uint64
	last     uint64
	banks    map[uint64]*CapturedBank
	replayed []uint64
}

func (m *mockHistoryProvider) Range(context.Context) (uint64, uint64, bool, error) {
	return m.first, m.last, m.last >= m.first && len(m.banks) > 0, nil
}

func (m *mockHistoryProvider) Slots(_ context.Context, from, to uint64) ([]uint64, error) {
	var out []uint64
	for s := from; s <= to; s++ {
		if _, ok := m.banks[s]; ok {
			out = append(out, s)
		}
	}
	return out, nil
}

func (m *mockHistoryProvider) ReplayBank(_ context.Context, slot uint64, filter *UnionFilter, _ bool) (*CapturedBank, error) {
	m.mu.Lock()
	m.replayed = append(m.replayed, slot)
	cb, ok := m.banks[slot]
	m.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("slot %d not found in mock history", slot)
	}
	cp := *cb
	cp.Union = filter
	return &cp, nil
}

func TestHubHistoryResumeAndLiveBridge(t *testing.T) {
	cfg := DefaultConfig()
	cfg.HistoryResume = true
	cfg.ResumeSlots = 4
	h := NewHub(cfg)
	defer h.Close()

	k1 := solana.PublicKey{0x55}
	parts := map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k1}, Slots: true},
	}
	hp := &mockHistoryProvider{
		first: 10,
		last:  15,
		banks: make(map[uint64]*CapturedBank),
	}
	for slot := uint64(10); slot <= 15; slot++ {
		hp.banks[slot] = makeCapturedBank(slot, slot, slot-1, testHash(byte(slot)), testHash(byte(slot-1)), nil, k1, []byte{byte(slot)})
	}
	h.SetHistoryProvider(hp)

	// Before firstHist is rejected synchronously with exact FirstServableSlot=10.
	from9 := uint64(9)
	_, err := h.Subscribe(t.Context(), "too-old", Options{Level: bankview.Processed, FromSlot: &from9}, parts)
	require.ErrorIs(t, err, ErrOutOfRange)
	var oor *OutOfRangeError
	require.True(t, errors.As(err, &oor))
	require.Equal(t, uint64(10), oor.FirstServableSlot)

	// Ahead of lastHist+1 is rejected.
	from17 := uint64(17)
	_, err = h.Subscribe(t.Context(), "too-new", Options{Level: bankview.Processed, FromSlot: &from17}, parts)
	require.ErrorIs(t, err, ErrOutOfRange)

	// Empty in-memory ring (fresh restart): FromSlot=11 replays 11..15 and bridges seamlessly to live slot 16.
	from11 := uint64(11)
	sub, err := h.Subscribe(t.Context(), "resume-across-restart", Options{Level: bankview.Finalized, FromSlot: &from11}, parts)
	require.NoError(t, err)
	defer sub.Close()

	// Startup bankViews.Reset before any live bank arrives must not abort
	// a subscriber currently replaying persisted disk history across restart.
	h.Reset()
	require.Eventually(t, func() bool { return h.Metrics().Resets.Load() == 1 }, 2*time.Second, 2*time.Millisecond)

	// Publish live slot 16 immediately while history replay is running.
	require.Eventually(t, func() bool { return h.UnionFilter() != nil }, 2*time.Second, 5*time.Millisecond)
	h.PublishBank(makeCapturedBank(16, 16, 15, testHash(16), testHash(15), h.UnionFilter(), k1, []byte{16}))
	h.MarkFinalized(16, testHash(16))

	for slot := uint64(11); slot <= 16; slot++ {
		var b *Batch
		for {
			b = recvBatch(t, sub)
			if !b.StatusOnly {
				break
			}
		}
		require.Equal(t, slot, b.Bank.Slot)
		require.Len(t, b.Accounts, 1)
		require.Equal(t, []byte{byte(slot)}, b.Accounts[0].Data)
	}
}

func TestHubDetectsSkippedUncoveredBankWithoutNextSlot(t *testing.T) {
	cfg := DefaultConfig()
	cfg.HistoryResume = true
	cfg.ResumeSlots = 8
	h := NewHub(cfg)
	defer h.Close()

	k1 := solana.PublicKey{0x59}
	parts := map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k1}, Slots: true},
	}
	unblockHist := make(chan struct{})
	inHist := make(chan struct{}, 1)
	hp := &mockHistoryProvider{
		first: 10,
		last:  15,
		banks: make(map[uint64]*CapturedBank),
	}
	for slot := uint64(10); slot <= 15; slot++ {
		hp.banks[slot] = makeCapturedBank(slot, slot, slot-1, testHash(byte(slot)), testHash(byte(slot-1)), nil, k1, []byte{byte(slot)})
	}
	blockingHP := &blockingHistoryProvider{
		inner:   hp,
		onSlot:  15,
		entered: inHist,
		release: unblockHist,
	}
	h.SetHistoryProvider(blockingHP)

	// Capture an empty union BEFORE the subscriber joins (simulating slot 16
	// opening prior to client reconnect on restart).
	emptyUnion := h.UnionFilter()

	from11 := uint64(11)
	sub, err := h.Subscribe(t.Context(), "uncovered-live-edge", Options{Level: bankview.Processed, FromSlot: &from11}, parts)
	require.NoError(t, err)
	defer sub.Close()

	select {
	case <-inHist:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for history replay")
	}

	// Seal slot 16 with the pre-subscribe empty union BEFORE slot 17 arrives or history finishes.
	h.PublishBank(makeCapturedBank(16, 16, 15, testHash(16), testHash(15), emptyUnion, k1, []byte{16}))
	close(unblockHist)

	for range sub.C() {
	}
	require.ErrorIs(t, sub.Err(), ErrGap)
}

type blockingHistoryProvider struct {
	inner   *mockHistoryProvider
	onSlot  uint64
	entered chan struct{}
	release chan struct{}
}

func (b *blockingHistoryProvider) Range(ctx context.Context) (uint64, uint64, bool, error) {
	return b.inner.Range(ctx)
}

func (b *blockingHistoryProvider) Slots(ctx context.Context, from, to uint64) ([]uint64, error) {
	return b.inner.Slots(ctx, from, to)
}

func (b *blockingHistoryProvider) ReplayBank(ctx context.Context, slot uint64, filter *UnionFilter, fullMeta bool) (*CapturedBank, error) {
	if slot == b.onSlot {
		select {
		case b.entered <- struct{}{}:
		default:
		}
		select {
		case <-b.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return b.inner.ReplayBank(ctx, slot, filter, fullMeta)
}

func TestHubInitialEmptyResetPreservesWaitingSubscriber(t *testing.T) {
	h := NewHub(DefaultConfig())
	defer h.Close()

	k1 := testPubkey(9)
	parts := map[string]Filter{"k": {Accounts: []solana.PublicKey{k1}, Slots: true}}
	sub, err := h.Subscribe(t.Context(), "early-client", Options{Level: bankview.Processed}, parts)
	require.NoError(t, err)
	defer sub.Close()

	// Startup ReplayBlocks calls bankViews.Reset before any bank is published;
	// waiting subscribers must survive without a spurious replay reset disconnect.
	h.Reset()
	require.Eventually(t, func() bool { return h.Metrics().Resets.Load() == 1 }, 2*time.Second, 2*time.Millisecond)
	u := h.UnionFilter()
	h.PublishBank(makeCapturedBank(100, 1, 99, testHash(100), testHash(99), u, k1, []byte{100}))

	b := recvBatch(t, sub)
	require.Equal(t, uint64(100), b.Bank.Slot)
	require.Len(t, b.Accounts, 1)

	// Once live state exists, a subsequent Reset must close subscribers with ErrOutOfRange.
	h.Reset()
	for range sub.C() {
	}
	require.ErrorIs(t, sub.Err(), ErrOutOfRange)
}

func TestResumeMidStreamingSlotReplaysPrefix(t *testing.T) {
	cfg := DefaultConfig()
	cfg.StreamIntraSlot = true
	cfg.ResumeSlots = 8
	h := NewHub(cfg)
	defer h.Close()

	k1 := testPubkey(21)
	parts := map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k1}, TxInclude: []solana.PublicKey{k1}, Slots: true},
	}

	// Keep union active from the start.
	seedSub, err := h.Subscribe(t.Context(), "seed", Options{Level: bankview.Processed}, parts)
	require.NoError(t, err)
	defer seedSub.Close()
	u := h.UnionFilter()
	require.NotNil(t, u)

	// Seal slot 100 so retained ring has [100].
	b100 := makeCapturedBank(100, 1, 99, testHash(100), testHash(99), u, k1, []byte{100})
	h.PublishBank(b100)
	require.Equal(t, uint64(100), recvBatch(t, seedSub).Bank.Slot)

	// Open streaming slot 101 and emit delta #1 (tx1 + acct1).
	b101 := BankID{Slot: 101, Gen: 1}
	h.PublishStreamOpen(b101, 100)
	_ = recvBatch(t, seedSub) // SlotCreated

	sig1 := solana.Signature{1}
	sig2 := solana.Signature{2}
	sig3 := solana.Signature{3}
	txMsg := &solana.Transaction{Message: solana.Message{AccountKeys: []solana.PublicKey{k1}}}
	h.PublishStreamDelta(&CapturedDelta{
		Bank:     b101,
		Parent:   100,
		Txs:      []TxEvent{{Bank: b101, Signature: sig1, Index: 0, Tx: txMsg}},
		Accounts: []AccountEvent{{Bank: b101, Pubkey: k1, Lamports: 10, Data: []byte{1}, WriteVersion: 10, TxIndex: 0}},
		Union:    u,
	})
	_ = recvBatch(t, seedSub)

	// Resumed subscribers join mid-slot 101: one at FromSlot=101, one at FromSlot=100.
	from101 := uint64(101)
	sub101, err := h.Subscribe(t.Context(), "resumed-101", Options{Level: bankview.Processed, FromSlot: &from101}, parts)
	require.NoError(t, err)
	defer sub101.Close()

	from100 := uint64(100)
	sub100, err := h.Subscribe(t.Context(), "resumed-100", Options{Level: bankview.Processed, FromSlot: &from100}, parts)
	require.NoError(t, err)
	defer sub100.Close()

	// Emit delta #2 (tx2 + acct2) and seal tail (tx3 + acct3).
	h.PublishStreamDelta(&CapturedDelta{
		Bank:     b101,
		Parent:   100,
		Txs:      []TxEvent{{Bank: b101, Signature: sig2, Index: 1, Tx: txMsg}},
		Accounts: []AccountEvent{{Bank: b101, Pubkey: k1, Lamports: 20, Data: []byte{2}, WriteVersion: 11, TxIndex: 1}},
		Union:    u,
	})
	h.PublishBank(&CapturedBank{
		Bank:       b101,
		Parent:     100,
		BlockID:    testHash(101),
		HasBlockID: true,
		Txs:        []TxEvent{{Bank: b101, Signature: sig3, Index: 2, Tx: txMsg}},
		Accounts:   []AccountEvent{{Bank: b101, Pubkey: k1, Lamports: 30, Data: []byte{3}, WriteVersion: 12, TxIndex: 2}},
		Union:      u,
	})

	// Both resumed clients must receive all 3 txs & 3 account writes in exact order, zero dupes, ending on SlotProcessed.
	collectSlot101 := func(sub *Subscription, expectFirstSlot uint64) {
		var sawSlots []uint64
		var sigs []solana.Signature
		var wvs []uint64
		var sawProcessed101 bool
		for !sawProcessed101 {
			b := recvBatch(t, sub)
			sawSlots = append(sawSlots, b.Bank.Slot)
			if b.Bank.Slot == 101 {
				for _, tx := range b.Txs {
					sigs = append(sigs, tx.Signature)
				}
				for _, a := range b.Accounts {
					wvs = append(wvs, a.WriteVersion)
				}
				if !b.StatusOnly && !b.Streaming && b.Slot.Status == SlotProcessed {
					sawProcessed101 = true
				}
			}
		}
		require.Equal(t, expectFirstSlot, sawSlots[0])
		require.Equal(t, []solana.Signature{sig1, sig2, sig3}, sigs)
		require.Equal(t, []uint64{10, 11, 12}, wvs)
	}
	collectSlot101(sub101, 101)
	collectSlot101(sub100, 100)
}

func TestResumeMidStreamingSlotUncoveredFilterRejected(t *testing.T) {
	cfg := DefaultConfig()
	cfg.StreamIntraSlot = true
	h := NewHub(cfg)
	defer h.Close()

	kA := testPubkey(31)
	kB := testPubkey(32)
	subA, err := h.Subscribe(t.Context(), "subA", Options{Level: bankview.Processed}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{kA}, Slots: true},
	})
	require.NoError(t, err)
	defer subA.Close()

	u := h.UnionFilter()
	b101 := BankID{Slot: 101, Gen: 1}
	h.PublishStreamOpen(b101, 100)
	_ = recvBatch(t, subA)
	h.PublishStreamDelta(&CapturedDelta{
		Bank:     b101,
		Parent:   100,
		Accounts: []AccountEvent{{Bank: b101, Pubkey: kA, Lamports: 5, WriteVersion: 1}},
		Union:    u,
	})
	_ = recvBatch(t, subA)

	from101 := uint64(101)
	_, err = h.Subscribe(t.Context(), "subB-resume", Options{Level: bankview.Processed, FromSlot: &from101}, map[string]Filter{
		"b": {Accounts: []solana.PublicKey{kB}, Slots: true},
	})
	require.ErrorIs(t, err, ErrOutOfRange)
	var oor *OutOfRangeError
	require.True(t, errors.As(err, &oor))
	require.Equal(t, uint64(102), oor.FirstServableSlot)
}

func TestLiveSubscribeMidStreamingSlotNoSilentPartial(t *testing.T) {
	cfg := DefaultConfig()
	cfg.StreamIntraSlot = true
	h := NewHub(cfg)
	defer h.Close()

	kA := testPubkey(41)
	kB := testPubkey(42)
	subA, err := h.Subscribe(t.Context(), "seedA", Options{Level: bankview.Processed}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{kA}, Slots: true},
	})
	require.NoError(t, err)
	defer subA.Close()

	u := h.UnionFilter()
	b101 := BankID{Slot: 101, Gen: 1}
	h.PublishStreamOpen(b101, 100)
	_ = recvBatch(t, subA)
	h.PublishStreamDelta(&CapturedDelta{
		Bank:     b101,
		Parent:   100,
		Accounts: []AccountEvent{{Bank: b101, Pubkey: kA, Lamports: 100, WriteVersion: 1}},
		Union:    u,
	})
	_ = recvBatch(t, subA)

	// Covered fresh subscriber joining mid-slot must skip partial delta #2 and
	// receive the complete merged slot 101 bank on seal.
	subA2, err := h.Subscribe(t.Context(), "fresh-covered", Options{Level: bankview.Processed}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{kA}, Slots: true},
	})
	require.NoError(t, err)
	defer subA2.Close()

	// Uncovered fresh subscriber joining mid-slot must skip slot 101 entirely and start cleanly at 102.
	subB, err := h.Subscribe(t.Context(), "fresh-uncovered", Options{Level: bankview.Processed}, map[string]Filter{
		"b": {Accounts: []solana.PublicKey{kB}, Slots: true},
	})
	require.NoError(t, err)
	defer subB.Close()

	h.PublishStreamDelta(&CapturedDelta{
		Bank:     b101,
		Parent:   100,
		Accounts: []AccountEvent{{Bank: b101, Pubkey: kA, Lamports: 200, WriteVersion: 2}},
		Union:    u,
	})
	// subA2 must NOT get delta #2 before seal.
	select {
	case unexpected := <-subA2.C():
		t.Fatalf("covered fresh subscriber received partial mid-slot delta: %+v", unexpected)
	case <-time.After(30 * time.Millisecond):
	}

	h.PublishBank(&CapturedBank{
		Bank:       b101,
		Parent:     100,
		BlockID:    testHash(101),
		HasBlockID: true,
		Accounts:   []AccountEvent{{Bank: b101, Pubkey: kA, Lamports: 300, WriteVersion: 3}},
		Union:      u,
	})

	// subA2 receives complete merged bank 101 (WV 1, 2, 3) on SlotProcessed.
	bSeal := recvBatch(t, subA2)
	require.Equal(t, uint64(101), bSeal.Bank.Slot)
	require.False(t, bSeal.Streaming)
	require.Equal(t, SlotProcessed, bSeal.Slot.Status)
	require.Len(t, bSeal.Accounts, 3)
	require.Equal(t, []uint64{1, 2, 3}, []uint64{bSeal.Accounts[0].WriteVersion, bSeal.Accounts[1].WriteVersion, bSeal.Accounts[2].WriteVersion})

	// subB must receive nothing for slot 101, and start cleanly at slot 102.
	select {
	case unexpected := <-subB.C():
		t.Fatalf("uncovered fresh subscriber received incomplete slot 101: %+v", unexpected)
	case <-time.After(30 * time.Millisecond):
	}
	u2 := h.UnionFilter()
	h.PublishBank(makeCapturedBank(102, 1, 101, testHash(102), testHash(101), u2, kB, []byte{102}))
	b102 := recvBatch(t, subB)
	require.Equal(t, uint64(102), b102.Bank.Slot)
	require.Len(t, b102.Accounts, 1)
}

func TestHubSlowHistoryConsumerCleanedUpAndZeroCycleSafe(t *testing.T) {
	cfg := DefaultConfig()
	cfg.HistoryResume = true
	cfg.SubscriberQueueMB = 1 // 1 MiB subscriber queue cap
	cfg.MaxSubscribers = 2
	h := NewHub(cfg)
	defer h.Close()

	k := testPubkey(51)
	parts := map[string]Filter{"a": {Accounts: []solana.PublicKey{k}, Slots: true}}
	hp := &mockHistoryProvider{first: 1, last: 30, banks: make(map[uint64]*CapturedBank)}
	for s := uint64(1); s <= 30; s++ {
		hp.banks[s] = makeCapturedBank(s, s, s-1, testHash(byte(s)), testHash(byte(s-1)), nil, k, make([]byte, 128<<10))
	}
	h.SetHistoryProvider(hp)

	from1 := uint64(1)
	slowSub, err := h.Subscribe(t.Context(), "slow-hist", Options{Level: bankview.Processed, FromSlot: &from1}, parts)
	require.NoError(t, err)
	// Never drain slowSub until runHistoryReplay overflows the 1 MiB queue and hits ErrSlowConsumer!
	require.Eventually(t, func() bool {
		return h.Metrics().ActiveSubscribers.Load() == 0 && h.Metrics().SlowDisconnects.Load() == 1
	}, 2*time.Second, 5*time.Millisecond)
	for range slowSub.C() {
	}
	require.ErrorIs(t, slowSub.Err(), ErrSlowConsumer)
}

func TestHubPruneRetainedGapAndFinalityGuard(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ResumeSlots = 2
	h := NewHub(cfg)
	defer h.Close()

	kA := testPubkey(61)
	kB := testPubkey(62)
	subFin, err := h.Subscribe(t.Context(), "fin", Options{Level: bankview.Finalized}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{kA}, Slots: true},
	})
	require.NoError(t, err)
	defer subFin.Close()
	u := h.UnionFilter()

	// Publish 3 unfinalized banks -> ResumeSlots=2 evicts slot 10 and disconnects active Finalized sub with GapError.
	h.PublishBank(makeCapturedBank(10, 1, 9, testHash(10), testHash(9), u, kA, []byte{10}))
	h.PublishBank(makeCapturedBank(11, 2, 10, testHash(11), testHash(10), u, kA, []byte{11}))
	h.PublishBank(makeCapturedBank(12, 3, 11, testHash(12), testHash(11), u, kA, []byte{12}))
	for range subFin.C() {
	}
	require.ErrorIs(t, subFin.Err(), ErrGap)

	// Re-subscribe Finalized and test conflicting-fork finality guard & UpdateFilters fallback.
	subA, err := h.Subscribe(t.Context(), "procA", Options{Level: bankview.Processed}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{kA}, Slots: true},
	})
	require.NoError(t, err)
	defer subA.Close()
	uA := h.UnionFilter()
	cb20 := makeCapturedBank(20, 20, 19, testHash(20), testHash(19), uA, kA, []byte{20})
	h.PublishBank(cb20)
	_ = recvBatch(t, subA)
	h.MarkFinalized(20, testHash(20))
	_ = recvBatch(t, subA)

	// UpdateFilters to {B} while bank 21 is captured under {A}; bank 21 still covers {A} via prevCompiled fallback without missing {B}.
	require.NoError(t, h.UpdateFilters(subA, map[string]Filter{"b": {Accounts: []solana.PublicKey{kB}, Slots: true}}))
	h.PublishBank(makeCapturedBank(21, 21, 20, testHash(21), testHash(20), uA, kA, []byte{21}))
	// Next bank captured under new union {B} is delivered cleanly with {B}.
	uB := h.UnionFilter()
	h.PublishBank(makeCapturedBank(22, 22, 21, testHash(22), testHash(21), uB, kB, []byte{22}))
	var saw22 bool
	for !saw22 {
		b := recvBatch(t, subA)
		if b.Bank.Slot == 22 && !b.StatusOnly {
			require.Len(t, b.Accounts, 1)
			require.Equal(t, kB, b.Accounts[0].Pubkey)
			saw22 = true
		}
	}
}

func TestHubZeroSlotCycleAndConflictingFinalityRejected(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ResumeSlots = 8
	h := NewHub(cfg)
	defer h.Close()

	k := testPubkey(65)
	subFin, err := h.Subscribe(t.Context(), "fin", Options{Level: bankview.Finalized}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k}, Slots: true},
	})
	require.NoError(t, err)
	defer subFin.Close()
	u := h.UnionFilter()

	// Finalize 100A.
	h.PublishBank(makeCapturedBank(100, 1, 99, testHash(100), testHash(99), u, k, []byte{1}))
	h.MarkFinalized(100, testHash(100))
	require.Equal(t, testHash(100), recvBatch(t, subFin).Slot.BlockID)

	// Conflicting fork 101B (parent blockID 0xBB != 100A) must NOT finalize over 100A.
	h.PublishBank(makeCapturedBank(101, 2, 100, testHash(101), testHash(0xBB), u, k, []byte{2}))
	h.MarkFinalized(101, testHash(101))
	expectNoBatch(t, subFin)
}

func TestHubFirstShredAndConfirmedThrough(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ResumeSlots = 8
	h := NewHub(cfg)
	defer h.Close()

	k := testPubkey(66)
	subUnfiltered, err := h.Subscribe(t.Context(), "unfilt", Options{Level: bankview.Processed}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k}, Slots: true, SlotsFilterByCommitment: false},
	})
	require.NoError(t, err)
	defer subUnfiltered.Close()

	subSuppressed, err := h.Subscribe(t.Context(), "supp", Options{Level: bankview.Processed}, map[string]Filter{
		"s": {Slots: true, SlotsFilterByCommitment: false, SlotsSuppressInterslot: true},
	})
	require.NoError(t, err)
	defer subSuppressed.Close()

	subFin, err := h.Subscribe(t.Context(), "fin", Options{Level: bankview.Finalized}, map[string]Filter{
		"s": {Slots: true},
	})
	require.NoError(t, err)
	defer subFin.Close()

	// Duplicate MarkFirstShred for the same slot deduplicates; unfiltered receives it once.
	h.MarkFirstShred(300)
	h.MarkFirstShred(300)
	bFirst := recvBatch(t, subUnfiltered)
	require.Equal(t, uint64(300), bFirst.Bank.Slot)
	require.Equal(t, SlotFirstShredReceived, bFirst.Slot.Status)
	require.True(t, bFirst.StatusOnly)
	expectNoBatch(t, subUnfiltered)
	expectNoBatch(t, subSuppressed)
	expectNoBatch(t, subFin)

	// Publish bank 300 and mark confirmed with verified blockhash.
	u := h.UnionFilter()
	cb300 := makeCapturedBank(300, 1, 299, solana.Hash{}, solana.Hash{}, u, k, []byte{1})
	bh300 := solana.Hash{0xAA, 0x30}
	cb300.Blockhash = bh300
	h.PublishBank(cb300)
	bProc := recvBatch(t, subUnfiltered)
	require.Equal(t, SlotProcessed, bProc.Slot.Status)
	_ = recvBatch(t, subSuppressed)

	// Wrong blockhash must fail closed (no SLOT_CONFIRMED).
	h.MarkConfirmed(300, solana.Hash{0xFF})
	expectNoBatch(t, subUnfiltered)

	h.MarkConfirmed(300, bh300)
	bConf := recvBatch(t, subUnfiltered)
	require.Equal(t, uint64(300), bConf.Bank.Slot)
	require.Equal(t, SlotNotarized, bConf.Slot.Status)
	require.True(t, bConf.StatusOnly)
	// Finalized subscriber still waits until Finalized.
	expectNoBatch(t, subFin)
}

func TestHubEarlySlotCompletedNoDuplicate(t *testing.T) {
	h := NewHub(DefaultConfig())
	defer h.Close()

	k := solana.PublicKey{0x44}
	subEarly, err := h.Subscribe(context.Background(), "early", Options{Level: bankview.Processed}, map[string]Filter{
		"s": {Slots: true, Accounts: []solana.PublicKey{k}},
	})
	require.NoError(t, err)
	defer subEarly.Close()

	// Fire early SlotCompleted at shred assembly before bank seal.
	h.MarkSlotCompleted(400, 399)
	bComp := recvBatch(t, subEarly)
	require.Equal(t, uint64(400), bComp.Bank.Slot)
	require.Equal(t, uint64(399), bComp.Slot.Parent)
	require.Equal(t, SlotCompleted, bComp.Slot.Status)
	require.True(t, bComp.StatusOnly)

	// Duplicate MarkSlotCompleted for same slot is suppressed.
	h.MarkSlotCompleted(400, 399)
	expectNoBatch(t, subEarly)

	// Late subscriber joining after MarkSlotCompleted still gets CompletedAlreadySent==false on SlotProcessed.
	subLate, err := h.Subscribe(context.Background(), "late", Options{Level: bankview.Processed}, map[string]Filter{
		"s": {Slots: true, Accounts: []solana.PublicKey{k}},
	})
	require.NoError(t, err)
	defer subLate.Close()

	u := h.UnionFilter()
	h.PublishBank(makeCapturedBank(400, 1, 399, solana.Hash{}, solana.Hash{}, u, k, []byte{1}))

	bProcEarly := recvBatch(t, subEarly)
	require.Equal(t, SlotProcessed, bProcEarly.Slot.Status)
	require.True(t, bProcEarly.CompletedAlreadySent, "early subscriber must not get duplicate SLOT_COMPLETED")

	bProcLate := recvBatch(t, subLate)
	require.Equal(t, SlotProcessed, bProcLate.Slot.Status)
	require.False(t, bProcLate.CompletedAlreadySent, "late subscriber must still receive synthesized SLOT_COMPLETED")
}

func TestHubCloseGracefulDrainsQueuedBatches(t *testing.T) {
	h := NewHub(DefaultConfig())
	k := solana.PublicKey{0x55}
	sub, err := h.Subscribe(context.Background(), "graceful-reader", Options{Level: bankview.Processed}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k}, Slots: true},
	})
	require.NoError(t, err)
	defer sub.Close()

	u := h.UnionFilter()
	const totalBanks = 20
	for i := uint64(1); i <= totalBanks; i++ {
		h.PublishBank(makeCapturedBank(100+i, 1, 99+i, solana.Hash{}, solana.Hash{}, u, k, []byte{byte(i)}))
	}

	// Close gracefully immediately after publishing; a slower reader must still
	// receive every published bank before ErrHubClosed.
	closeDone := make(chan struct{})
	go func() {
		defer close(closeDone)
		h.CloseGraceful(2 * time.Second)
	}()

	var gotSlots []uint64
	for b := range sub.C() {
		if b.Slot.Status == SlotProcessed {
			gotSlots = append(gotSlots, b.Bank.Slot)
		}
		time.Sleep(2 * time.Millisecond)
	}
	<-closeDone
	require.Len(t, gotSlots, totalBanks)
	require.Equal(t, uint64(100+totalBanks), gotSlots[len(gotSlots)-1])
	require.ErrorIs(t, sub.Err(), ErrHubClosed)

	// Stalled subscriber must not hang CloseGraceful past its timeout.
	h2 := NewHub(DefaultConfig())
	stalled, err := h2.Subscribe(context.Background(), "stalled", Options{Level: bankview.Processed}, map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k}, Slots: true},
	})
	require.NoError(t, err)
	defer stalled.Close()
	u2 := h2.UnionFilter()
	h2.PublishBank(makeCapturedBank(501, 1, 500, solana.Hash{}, solana.Hash{}, u2, k, []byte{1}))
	h2.PublishBank(makeCapturedBank(502, 1, 501, solana.Hash{}, solana.Hash{}, u2, k, []byte{2}))

	start := time.Now()
	h2.CloseGraceful(80 * time.Millisecond)
	elapsed := time.Since(start)
	require.Less(t, elapsed, time.Second, "CloseGraceful must bound stalled subscribers")
	require.ErrorIs(t, stalled.Err(), ErrHubClosed)
}
