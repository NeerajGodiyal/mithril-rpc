package feed

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

type testModule struct {
	name   string
	acct   solana.PublicKey
	mu     sync.Mutex
	events []AccountEvent
	done   chan struct{}
	once   sync.Once
}

func (m *testModule) Name() string     { return m.name }
func (m *testModule) Options() Options { return Options{Level: bankview.Processed} }
func (m *testModule) Filters() map[string]Filter {
	return map[string]Filter{"watch": {Accounts: []solana.PublicKey{m.acct}, Slots: true}}
}
func (m *testModule) OnBatch(_ context.Context, b *Batch) error {
	m.mu.Lock()
	m.events = append(m.events, b.Accounts...)
	n := len(m.events)
	m.mu.Unlock()
	if n >= 2 {
		m.once.Do(func() { close(m.done) })
	}
	return nil
}

func TestRunModulesReceivesBatches(t *testing.T) {
	h := NewHub(DefaultConfig())
	defer h.Close()

	k := testPubkey(42)
	mod := &testModule{
		name: "test-mod-" + t.Name(),
		acct: k,
		done: make(chan struct{}),
	}
	Register(mod)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	require.NoError(t, RunModules(ctx, h, []string{mod.name}))

	// Wait briefly for module subscription to register in union filter.
	require.Eventually(t, func() bool {
		return h.UnionFilter() != nil
	}, time.Second, 5*time.Millisecond)

	u := h.UnionFilter()
	h.PublishBank(makeCapturedBank(1, 1, 0, testHash(1), testHash(0), u, k, []byte{1}))
	h.PublishBank(makeCapturedBank(2, 2, 1, testHash(2), testHash(1), u, k, []byte{2}))

	select {
	case <-mod.done:
	case <-time.After(2 * time.Second):
		t.Fatal("module did not receive expected batches")
	}
	mod.mu.Lock()
	defer mod.mu.Unlock()
	require.Len(t, mod.events, 2)
	require.Equal(t, uint64(11), mod.events[0].WriteVersion)
	require.Equal(t, uint64(22), mod.events[1].WriteVersion)
}

type slowRestartModule struct {
	name      string
	acct      solana.PublicKey
	mu        sync.Mutex
	seenSlots []uint64
	blockCh   chan struct{}
	doneCh    chan struct{}
	doneOnce  sync.Once
}

func (m *slowRestartModule) Name() string     { return m.name }
func (m *slowRestartModule) Options() Options { return Options{Level: bankview.Processed} }
func (m *slowRestartModule) Filters() map[string]Filter {
	return map[string]Filter{"watch": {Accounts: []solana.PublicKey{m.acct}, Slots: true}}
}
func (m *slowRestartModule) OnBatch(_ context.Context, b *Batch) error {
	m.mu.Lock()
	first := len(m.seenSlots) == 0
	m.seenSlots = append(m.seenSlots, b.Bank.Slot)
	// Finish once we observe slot 11 after the streaming gap on slot 11.
	hasSealed11 := !b.Streaming && !b.StatusOnly && b.Bank.Slot == 11
	m.mu.Unlock()
	if first {
		<-m.blockCh
	}
	if hasSealed11 {
		m.doneOnce.Do(func() { close(m.doneCh) })
	}
	return nil
}

func TestRunModulesRestartCursorIgnoresStreamingAndStatusOnly(t *testing.T) {
	cfg := DefaultConfig()
	cfg.StreamIntraSlot = true
	cfg.SubscriberQueueMB = 1 // 1 MiB subscriber queue; overflow with 64 KiB payloads to trigger ErrSlowConsumer
	cfg.ResumeSlots = 64
	h := NewHub(cfg)
	defer h.Close()

	k := testPubkey(77)
	mod := &slowRestartModule{
		name:    "test-mod-cursor-" + t.Name(),
		acct:    k,
		blockCh: make(chan struct{}),
		doneCh:  make(chan struct{}),
	}
	Register(mod)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	require.NoError(t, RunModules(ctx, h, []string{mod.name}))

	require.Eventually(t, func() bool {
		return h.UnionFilter() != nil
	}, time.Second, 5*time.Millisecond)
	u := h.UnionFilter()

	// Sealed slot 10 advances lastSlot=10.
	h.PublishBank(makeCapturedBank(10, 1, 9, testHash(10), testHash(9), u, k, []byte{10}))
	// Give OnBatch a moment to enter first batch and block on blockCh.
	require.Eventually(t, func() bool {
		mod.mu.Lock()
		defer mod.mu.Unlock()
		return len(mod.seenSlots) >= 1
	}, time.Second, 5*time.Millisecond)

	// Publish streaming deltas for slot 11 totaling >1 MiB while blocked to trigger
	// ErrSlowConsumer, then seal slot 11 cleanly (small payload in the ring) so
	// restarting from slot 10+1=11 delivers full sealed slot 11 without overflowing
	// the 1 MiB queue on backfill.
	b11 := BankID{Slot: 11, Gen: 2}
	h.PublishStreamOpen(b11, 10)
	bigDelta := make([]byte, 384<<10)
	for i := 0; i < 4; i++ {
		bigDelta[0] = byte(i + 1)
		h.PublishStreamDelta(&CapturedDelta{
			Bank:   b11,
			Parent: 10,
			Accounts: []AccountEvent{{
				Bank:         b11,
				Pubkey:       k,
				Owner:        testPubkey(2),
				Lamports:     99 + uint64(i),
				Data:         append([]byte(nil), bigDelta...),
				WriteVersion: uint64(111 + i),
			}},
			Union: u,
		})
	}
	h.PublishBank(makeCapturedBank(11, 2, 10, testHash(11), testHash(10), u, k, []byte{11}))
	require.Eventually(t, func() bool {
		return h.Metrics().SlowDisconnects.Load() >= 1
	}, 2*time.Second, 5*time.Millisecond, "expected slow consumer eviction before unblocking module")
	close(mod.blockCh)

	select {
	case <-mod.doneCh:
	case <-time.After(3 * time.Second):
		t.Fatal("module did not restart cleanly at slot 11")
	}
}

type gapRecoverModule struct {
	name   string
	acct   solana.PublicKey
	got10  chan struct{}
	got15  chan struct{}
	once10 sync.Once
	once15 sync.Once
}

func (m *gapRecoverModule) Name() string     { return m.name }
func (m *gapRecoverModule) Options() Options { return Options{Level: bankview.Processed} }
func (m *gapRecoverModule) Filters() map[string]Filter {
	return map[string]Filter{"a": {Accounts: []solana.PublicKey{m.acct}, Slots: true}}
}
func (m *gapRecoverModule) OnBatch(_ context.Context, b *Batch) error {
	if b.Bank.Slot == 10 && !b.StatusOnly {
		m.once10.Do(func() { close(m.got10) })
	}
	if b.Bank.Slot == 15 && !b.StatusOnly {
		m.once15.Do(func() { close(m.got15) })
	}
	return nil
}

func TestRunModulesRecoversFromErrGap(t *testing.T) {
	cfg := DefaultConfig()
	h := NewHub(cfg)
	defer h.Close()

	k := testPubkey(79)
	mod := &gapRecoverModule{name: "test-mod-gap-" + t.Name(), acct: k, got10: make(chan struct{}), got15: make(chan struct{})}
	Register(mod)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	wait, err := RunModulesWithWait(ctx, h, []string{mod.name})
	require.NoError(t, err)

	require.Eventually(t, func() bool { return h.UnionFilter() != nil }, time.Second, 5*time.Millisecond)
	u := h.UnionFilter()

	h.PublishBank(makeCapturedBank(10, 1, 9, testHash(10), testHash(9), u, k, []byte{10}))
	select {
	case <-mod.got10:
	case <-time.After(time.Second):
		t.Fatal("module did not receive initial slot 10")
	}
	// Inject incomplete bank at slot 11 -> triggers ErrGap; module must recover and still receive slot 15!
	h.PublishBank(&CapturedBank{Bank: BankID{Slot: 11, Gen: 2}, Parent: 10, Incomplete: true, IncompleteReason: "gap"})
	require.Eventually(t, func() bool { return h.Metrics().GapDisconnects.Load() >= 1 }, time.Second, 5*time.Millisecond)

	h.PublishBank(makeCapturedBank(15, 3, 14, testHash(15), testHash(14), u, k, []byte{15}))
	select {
	case <-mod.got15:
	case <-time.After(3 * time.Second):
		t.Fatal("module failed to recover after ErrGap")
	}
	cancel()
	wait()
}
