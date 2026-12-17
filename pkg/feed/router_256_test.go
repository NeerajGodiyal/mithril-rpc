package feed

import (
	"context"
	"encoding/binary"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

type parallelHistProvider struct {
	slots    []uint64
	inFlight atomic.Int32
	maxConc  atomic.Int32
}

func (p *parallelHistProvider) Range(_ context.Context) (uint64, uint64, bool, error) {
	if len(p.slots) == 0 {
		return 0, 0, false, nil
	}
	return p.slots[0], p.slots[len(p.slots)-1], true, nil
}

func (p *parallelHistProvider) Slots(_ context.Context, from, to uint64) ([]uint64, error) {
	var out []uint64
	for _, s := range p.slots {
		if s >= from && s <= to {
			out = append(out, s)
		}
	}
	return out, nil
}

func (p *parallelHistProvider) ReplayBank(_ context.Context, slot uint64, union *UnionFilter, _ bool) (*CapturedBank, error) {
	cur := p.inFlight.Add(1)
	for {
		prev := p.maxConc.Load()
		if cur <= prev || p.maxConc.CompareAndSwap(prev, cur) {
			break
		}
	}
	// Deliberately delay earlier slots slightly longer so workers finish out of order.
	if slot%2 == 0 {
		time.Sleep(15 * time.Millisecond)
	} else {
		time.Sleep(3 * time.Millisecond)
	}
	p.inFlight.Add(-1)
	return &CapturedBank{
		Bank:   BankID{Slot: slot, Gen: slot},
		Parent: slot - 1,
		Union:  union,
	}, nil
}

func TestParallelHistoryReplayPreservesStrictOrderAndImpliedConfirmed(t *testing.T) {
	cfg := DefaultConfig()
	cfg.HistoryResume = true
	h := NewHub(cfg)
	defer h.Close()

	var slots []uint64
	for s := uint64(100); s < 116; s++ {
		slots = append(slots, s)
	}
	hp := &parallelHistProvider{slots: slots}
	h.SetHistoryProvider(hp)

	from := uint64(100)
	sub, err := h.Subscribe(context.Background(), "hist", Options{
		Level:    bankview.Processed,
		FromSlot: &from,
	}, map[string]Filter{"s": {Slots: true}})
	require.NoError(t, err)
	defer sub.Close()

	var procSlots []uint64
	var impliedFinCount int
	for len(procSlots) < len(slots) || impliedFinCount < len(slots) {
		select {
		case b := <-sub.C():
			if b.Slot.Status == SlotProcessed {
				procSlots = append(procSlots, b.Bank.Slot)
			} else if b.Slot.Status == SlotFinalized {
				require.True(t, b.ImpliedConfirmed, "history SlotFinalized must set ImpliedConfirmed for Processed subscribers")
				impliedFinCount++
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timeout draining history: proc=%d fin=%d", len(procSlots), impliedFinCount)
		}
	}
	require.Equal(t, slots, procSlots, "parallel history pipeline must emit strictly ordered slots")
	require.GreaterOrEqual(t, hp.maxConc.Load(), int32(2), "expected parallel history workers to overlap")
}

func TestHubRouterScalesBeyond64Subscribers(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxSubscribers = 128
	h := NewHub(cfg)
	defer h.Close()

	const nSubs = 80
	subs := make([]*Subscription, nSubs)
	keys := make([]solana.PublicKey, nSubs)
	for i := 0; i < nSubs; i++ {
		binary.LittleEndian.PutUint64(keys[i][:8], uint64(i+1))
		sub, err := h.Subscribe(context.Background(), "", Options{Level: bankview.Processed}, map[string]Filter{
			"a": {Accounts: []solana.PublicKey{keys[i]}},
		})
		require.NoError(t, err)
		subs[i] = sub
		defer sub.Close()
	}

	accts := make([]AccountEvent, nSubs)
	for i := 0; i < nSubs; i++ {
		accts[i] = AccountEvent{
			Bank:         BankID{Slot: 10, Gen: 1},
			Pubkey:       keys[i],
			Lamports:     uint64(1000 + i),
			WriteVersion: uint64(i + 1),
		}
	}
	h.PublishBank(&CapturedBank{
		Bank:     BankID{Slot: 10, Gen: 1},
		Parent:   9,
		Union:    h.UnionFilter(),
		Accounts: accts,
	})

	for i := 0; i < nSubs; i++ {
		select {
		case b := <-subs[i].C():
			require.Len(t, b.Accounts, 1)
			require.Equal(t, keys[i], b.Accounts[0].Pubkey)
			require.Equal(t, uint64(1000+i), b.Accounts[0].Lamports)
		case <-time.After(3 * time.Second):
			t.Fatalf("sub %d timed out", i)
		}
	}
}
