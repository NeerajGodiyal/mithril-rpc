package turbine

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gagliardetto/solana-go"
)

func BenchmarkMerkleRootZeroAlloc(b *testing.B) {
	// Construct a valid 6-level Merkle data shred packet (1203B payload).
	packet := make([]byte, packetDataSize)
	packet[shredVariantOffset] = merkleDataChained | 6
	shred, err := ParseShred(packet)
	if err != nil {
		// Fill minimal valid data size header (dataHeaderSize = 88).
		packet[dataSizeOffset] = dataHeaderSize
		shred, err = ParseShred(packet)
		if err != nil {
			b.Fatalf("ParseShred: %v", err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sink solana.Hash
	for i := 0; i < b.N; i++ {
		h, err := shred.MerkleRoot()
		if err != nil {
			b.Fatal(err)
		}
		sink = h
	}
	_ = sink
}

func BenchmarkSlotStateCompleteEarlyLast(b *testing.B) {
	const numShreds = 2048
	shreds := make([]*Shred, numShreds)
	for i := 0; i < numShreds; i++ {
		flags := byte(0)
		if i == numShreds-1 {
			flags = shredFlagLastShredInSlot
		}
		shreds[i] = &Shred{
			Type:  ShredTypeData,
			Slot:  42,
			Index: uint32(i),
			Flags: flags,
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		s := &slotState{
			slot:      42,
			fecSets:   make(map[uint32]*fecState),
			lastIndex: ^uint32(0),
		}
		// Worst-case arrival order: last shred arrives FIRST, then 0..numShreds-2.
		if err := s.addDataShred(shreds[numShreds-1]); err != nil {
			b.Fatal(err)
		}
		for i := 0; i < numShreds-1; i++ {
			if err := s.addDataShred(shreds[i]); err != nil {
				b.Fatal(err)
			}
			_ = s.complete()
		}
		if !s.complete() {
			b.Fatal("expected complete")
		}
	}
}

func TestFECStateInlineAndOverflow(t *testing.T) {
	f := &fecState{slot: 100, fecSetIndex: 0}
	for i := uint32(0); i < fecInlineCap+8; i++ {
		f.setData(i, &Shred{Slot: 100, Index: i})
	}
	if f.numData() != fecInlineCap+8 {
		t.Fatalf("numData = %d, want %d", f.numData(), fecInlineCap+8)
	}
	// Overwrite existing entry must not double-count.
	f.setData(5, &Shred{Slot: 100, Index: 5})
	f.setData(fecInlineCap+2, &Shred{Slot: 100, Index: fecInlineCap + 2})
	if f.numData() != fecInlineCap+8 {
		t.Fatalf("numData after overwrite = %d, want %d", f.numData(), fecInlineCap+8)
	}
	// Clear inline and overflow entries.
	f.setData(5, nil)
	f.setData(fecInlineCap+2, nil)
	if f.numData() != fecInlineCap+6 {
		t.Fatalf("numData after nil = %d, want %d", f.numData(), fecInlineCap+6)
	}

	for pos := uint16(0); pos < fecInlineCap+4; pos++ {
		f.setCoding(pos, &Shred{Slot: 100, Type: ShredTypeCode, Position: pos})
	}
	if f.numCoding() != fecInlineCap+4 {
		t.Fatalf("numCoding = %d, want %d", f.numCoding(), fecInlineCap+4)
	}
	if f.getCoding(0) == nil || f.getCoding(0).Position != 0 {
		t.Fatalf("unexpected coding shred at 0: %+v", f.getCoding(0))
	}
	f.setCoding(0, nil)
	if f.getCoding(0) != nil || f.getCoding(1) == nil || f.getCoding(1).Position != 1 {
		t.Fatalf("unexpected coding shred state after clearing 0: [0]=%+v [1]=%+v", f.getCoding(0), f.getCoding(1))
	}
}

func TestEntryPrefetchParallelSingleSlot(t *testing.T) {
	a := NewSlotAssembler()
	var active atomic.Int32
	var maxConcurrent atomic.Int32
	// Install 4 complete batches for one slot and a verifier callback that
	// briefly overlaps so >=2 workers must process the same live-tip slot
	// concurrently and releasePrefetchLocked drains cleanly.
	verifier := newTransactionVerifier(4, 32, func(tx *solana.Transaction) error {
		cur := active.Add(1)
		for {
			prev := maxConcurrent.Load()
			if cur <= prev || maxConcurrent.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
		active.Add(-1)
		return nil
	})
	defer verifier.closeAndWait()

	pool := newEntryPrefetchPool(context.Background(), a, verifier)
	defer pool.closeAndWait()

	entryBytes := prefetchTestPayload(t, verifierSignedTransactions(t, 1))
	a.mu.Lock()
	s := &slotState{
		slot:      555,
		fecSets:   make(map[uint32]*fecState),
		lastIndex: ^uint32(0),
	}
	a.slots[555] = s
	for i := uint32(0); i < 4; i++ {
		sh := &Shred{
			Type:  ShredTypeData,
			Slot:  555,
			Index: i,
			Flags: shredFlagDataComplete,
			Data:  append([]byte(nil), entryBytes...),
		}
		s.shreds.set(i, sh)
		s.completeBatches = append(s.completeBatches, shredBatchRange{start: i, end: i})
	}
	a.prefetchEntriesLocked(s)
	a.mu.Unlock()

	// Wait for all 4 batches to become ready and verified.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		a.mu.Lock()
		nReady := 0
		var batches []*prefetchedShredBatch
		if s.prefetch != nil {
			for _, b := range s.prefetch.batches {
				select {
				case <-b.ready:
					nReady++
					batches = append(batches, b)
				default:
				}
			}
		}
		a.mu.Unlock()
		if nReady == 4 {
			for _, b := range batches {
				if b.verification != nil {
					b.verification.wait()
				}
			}
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	a.mu.Lock()
	a.releasePrefetchLocked(s)
	a.mu.Unlock()
	pool.closeAndWait()

	if maxConcurrent.Load() < 2 {
		t.Fatalf("expected >=2 parallel prefetch workers on one slot, got maxConcurrent=%d", maxConcurrent.Load())
	}
}

func BenchmarkFECRecoveryPrepareInline(b *testing.B) {
	a := NewSlotAssembler()
	s := &slotState{
		slot:    777,
		fecSets: make(map[uint32]*fecState, 1),
	}
	fec := &fecState{
		slot:        777,
		fecSetIndex: 0,
		layout:      fecLayout{dataShreds: 32, codingShreds: 32, shardSize: 1000},
		haveLayout:  true,
	}
	for i := uint32(0); i < 31; i++ {
		fec.setData(i, &Shred{Slot: 777, Type: ShredTypeData, Index: i})
	}
	fec.setCoding(0, &Shred{Slot: 777, Type: ShredTypeCode, Position: 0})
	s.fecSets[0] = fec
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		job, _, err := a.prepareFECRecoveryLocked(s, 0)
		if err != nil || job == nil {
			b.Fatalf("prepareFECRecoveryLocked: job=%v err=%v", job, err)
		}
	}
}
