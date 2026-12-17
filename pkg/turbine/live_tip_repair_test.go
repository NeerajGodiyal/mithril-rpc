package turbine

import (
	"fmt"
	"math/rand"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/gossip"
)

func TestAtLiveTip(t *testing.T) {
	for _, tc := range []struct {
		frontier, newest uint64
		want             bool
	}{
		{0, 0, false}, {0, 500, false}, {500, 0, false}, // nothing known yet
		{500, 500, true}, {501, 500, true}, {500, 500 + liveTipMaxLag, true},
		{500, 501 + liveTipMaxLag, false}, {500, 100000, false}, // catch-up
	} {
		if got := atLiveTip(tc.frontier, tc.newest); got != tc.want {
			t.Errorf("atLiveTip(%d, %d) = %t", tc.frontier, tc.newest, got)
		}
	}
}

// Catch-up with few slots incomplete looks like the tip by the number of slots
// to repair; it must keep its own policies and peers.
func TestRepairScanFindsTipByDistance(t *testing.T) {
	a := NewSlotAssembler()
	a.maxObservedSlot = 100000
	a.PrioritizeRepairSlot(501)
	if _, _, live := a.repairRequestsTiered(64, 64, time.Now(), 500); live {
		t.Fatal("one slot to repair far behind the tip is catch-up")
	}
	if _, _, live := a.repairRequestsTiered(64, 64, time.Now(), 99998); !live {
		t.Fatal("replay two slots behind is at the tip")
	}
	if a.repairScans.Load() != 2 || a.repairScanHeld.Load() == 0 || a.repairScanHeldMax.Load() == 0 {
		t.Fatal("scan time not recorded")
	}
	defer func(on bool) { liveTipRepair = on }(liveTipRepair)
	liveTipRepair = false
	if _, _, live := a.repairRequestsTiered(64, 64, time.Now(), 99998); live {
		t.Fatal("switched off")
	}
}

// One FEC set of the newest slot, with a data and a coding shred held.
func fillingSlot(a *SlotAssembler, slot uint64, at time.Time) *fecState {
	fec := &fecState{
		slot:   slot,
		layout: fecLayout{dataShreds: 32, codingShreds: 32}, haveLayout: true, lastTurbineAt: at,
	}
	fec.setData(0, &Shred{Slot: slot})
	fec.setCoding(0, &Shred{Slot: slot})
	a.slots[slot] = &slotState{
		slot: slot, shreds: newShredStoreFromMap(map[uint32]*Shred{0: {Slot: slot}}), fecSets: map[uint32]*fecState{0: fec},
		firstShredAt: at, haveLast: true, lastIndex: 31,
	}
	a.maxObservedSlot = slot
	a.PrioritizeRepairSlot(slot)
	return fec
}

func TestLiveTipRepairWaitsForSetTurbineIsFilling(t *testing.T) {
	a := NewSlotAssembler()
	now := time.Now()
	fillingSlot(a, 900, now)
	requested := func(at time.Time, frontier uint64) int {
		priority, _, _ := a.repairRequestsTiered(4, 64, at, frontier)
		if len(priority) == 0 {
			return 0
		}
		return len(priority[0].MissingDataShreds)
	}
	if got := requested(now.Add(liveTipFirstFECGrace/2), 899); got != 0 {
		t.Fatalf("requested %d shreds Turbine is delivering", got)
	}
	if got := requested(now.Add(liveTipFirstFECGrace+time.Millisecond), 899); got == 0 {
		t.Fatal("nothing requested after the grace")
	}
	if got := requested(now.Add(liveTipFirstFECGrace/2), 100); got == 0 {
		t.Fatal("catch-up must not wait")
	}
	a.maxObservedSlot = 903 // an older slot at the tip does not wait either
	if got := requested(now.Add(liveTipFirstFECGrace/2), 899); got == 0 {
		t.Fatal("a slot behind the newest must not wait")
	}
}

// A trickle of repair responses must not keep a set waiting.
func TestRepairedShredsDoNotRenewGrace(t *testing.T) {
	shreds := generatedAlpenglowDataShreds(t)
	if len(shreds) < 2 {
		t.Skip("generator gave one shred")
	}
	a := NewSlotAssembler()
	if _, err := a.addShredFrom(shreds[0], false); err != nil {
		t.Fatal(err)
	}
	fec := a.slots[shreds[0].Slot].fecSets[shreds[0].FECSetIndex]
	if fec == nil || fec.lastTurbineAt.IsZero() {
		t.Fatal("Turbine shred not noted")
	}
	before := fec.lastTurbineAt
	time.Sleep(2 * time.Millisecond)
	if _, err := a.addShredFrom(shreds[1], true); err != nil {
		t.Fatal(err)
	}
	if fec := a.slots[shreds[0].Slot]; fec != nil {
		if set := fec.fecSets[shreds[0].FECSetIndex]; set != nil && set.lastTurbineAt != before {
			t.Fatal("a repaired shred renewed the grace")
		}
	}
}

func TestLiveTipPolicies(t *testing.T) {
	if got, want := headPolicy(repairRetryHeadNearMissing), (retryPolicy{repairRetryHeadNear, 1, repairMaxAttemptsHead}); got != want {
		t.Fatalf("catch-up head policy = %+v", got)
	}
	if got, want := bulkPolicy(), (retryPolicy{repairRetryBulk, 1, repairMaxAttemptsBulk}); got != want {
		t.Fatalf("catch-up bulk policy = %+v", got)
	}
	for missing, want := range map[int]retryPolicy{
		repairHeadFanoutMaxMissing:     {liveTipRetryHeadEndgame, 2, repairMaxAttemptsHeadEndgame},
		repairHeadFanoutMaxMissing + 1: {liveTipRetryHeadNear, 1, liveTipMaxAttempts},
		repairRetryHeadNearMissing + 1: {liveTipRetryHeadFar, 1, liveTipMaxAttempts},
	} {
		if got := liveTipHeadPolicy(missing); got != want {
			t.Errorf("liveTipHeadPolicy(%d) = %+v, want %+v", missing, got, want)
		}
	}
}

// The first request of a tier follows the head's policy, the others the rest's:
// in catch-up the head's must not reach the slots behind it.
func TestSendTierPolicyPerRequest(t *testing.T) {
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	peers := make([]gossip.RepairPeer, 4)
	for i := range peers {
		peers[i] = gossip.RepairPeer{Addr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 40000 + i}}
		peers[i].Pubkey[0] = byte(i + 1)
	}
	c := newPacingTestClient(t)
	head := retryPolicy{time.Nanosecond, 1, 2}
	reqs := []SlotRepairRequest{{Slot: 10, MissingDataShreds: []uint32{1}}, {Slot: 11, MissingDataShreds: []uint32{1}}}
	sends := func() (at [2]uint8) {
		c.sendTier(conn, peers, reqs, 100, &head, retryPolicy{time.Hour, 1, 2}, time.Second)
		for i, slot := range []uint64{10, 11} {
			if inf := c.inflight[shredKey{kind: repairRequestWindowIndex, slot: slot, index: 1}]; inf != nil {
				at[i] = inf.concurrent
			}
		}
		return at
	}
	if got := sends(); got != [2]uint8{2, 1} {
		t.Fatalf("attempts = %v, want the head's second only", got)
	}
}

// The scan starts past the shreds held from the start and tracks the highest
// index; both must give what a scan from 0 over the map gives.
func TestRepairScanStartMatchesFullScan(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	for round := range 200 {
		s := newRepairSelectionSlot(7)
		n := 40 + rng.Intn(300)
		for range 12 {
			for range rng.Intn(60) {
				i := uint32(rng.Intn(n))
				if rng.Intn(2) == 0 {
					i = uint32(rng.Intn(s.shreds.len() + 1)) // fill from the start
				}
				s.shreds.set(i, &Shred{Slot: 7, Index: i})
			}
			fresh := newRepairSelectionSlot(7)
			s.shreds.forEach(func(i uint32, sh *Shred) {
				fresh.shreds.set(i, sh)
			})
			got, gotOK := s.repairRequest(64)
			want, wantOK := fresh.repairRequest(64)
			if gotOK != wantOK || !reflect.DeepEqual(got, want) {
				t.Fatalf("round %d: %+v, want %+v", round, got, want)
			}
		}
	}
}

// The scan holds the assembler's lock, which every received shred takes, up to
// 40 times a second at the tip. Today's slot has about 1,000 data shreds.
func BenchmarkRepairScanAtTip(b *testing.B) {
	for _, data := range []int{1000, 20000} {
		b.Run(fmt.Sprintf("data=%d", data), func(b *testing.B) {
			a := NewSlotAssembler()
			now := time.Now()
			for slot := uint64(900); slot < 903; slot++ {
				s := newRepairSelectionSlot(slot)
				for set := 0; set < data/32; set++ {
					first := uint32(set * 32)
					fec := &fecState{slot: slot, fecSetIndex: first, layout: fecLayout{dataShreds: 32, codingShreds: 32}, haveLayout: true, lastTurbineAt: now}
					fec.setCoding(0, &Shred{})
					for i := first; i < first+32; i++ {
						if (i*7)%25 != 0 { // 4% missing, spread over the sets
							sh := &Shred{Slot: slot, Index: i}
							s.shreds.set(i, sh)
							fec.setData(i-first, sh)
						}
					}
					s.fecSets[first] = fec
				}
				a.slots[slot] = s
				a.PrioritizeRepairSlot(slot)
			}
			a.maxObservedSlot = 902
			for b.Loop() {
				a.repairRequestsTiered(repairMaxSlotsPerScan, repairMaxMissingPerSlot, now.Add(time.Second), 900)
			}
		})
	}
}

func TestTurbineSlotDropsConcurrentAndIncompletePreviousSlot(t *testing.T) {
	before := KernelShredDrops()
	var d socketDrops
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 200 {
				d.observe(uint32(i + id))
			}
		}(g)
	}
	wg.Wait()
	if got := KernelShredDrops() - before; got != 202 {
		t.Fatalf("drop counter delta = %d, want 202 (concurrent out-of-order observations must not underflow)", got)
	}

	// Post-wrap stale pre-wrap observations (> last) must be rejected while
	// genuine wraparounds and subsequent increments are counted once.
	beforeWrap := KernelShredDrops()
	var w socketDrops
	w.observe(0xFFFFFFFC)
	w.observe(4)          // wraparound: +8
	w.observe(0xFFFFFFFE) // stale pre-wrap sample (> last): must be ignored
	w.observe(2)          // stale post-wrap sample (< last): must be ignored
	w.observe(6)          // +2
	if got := KernelShredDrops() - beforeWrap; got != uint64(0xFFFFFFFC)+10 {
		t.Fatalf("post-wrap drop delta = %#x, want %#x", got, uint64(0xFFFFFFFC)+10)
	}

	// Multi-goroutine wraparound stress test.
	beforeConcWrap := KernelShredDrops()
	var cw socketDrops
	cw.observe(0xFFFFFFF0)
	var wgWrap sync.WaitGroup
	for g := range 4 {
		wgWrap.Add(1)
		go func(id int) {
			defer wgWrap.Done()
			for i := range 64 {
				cw.observe(uint32(0xFFFFFFF0) + uint32(i+id))
			}
		}(g)
	}
	wgWrap.Wait()
	if got := KernelShredDrops() - beforeConcWrap; got != uint64(0xFFFFFFF0)+66 {
		t.Fatalf("concurrent wraparound drop delta = %#x, want %#x", got, uint64(0xFFFFFFF0)+66)
	}

	a := NewSlotAssembler()
	if a.HasIncompletePreviousSlot(0) || a.HasIncompletePreviousSlot(100) {
		t.Fatal("empty assembler must report false")
	}
	a.slots[99] = &slotState{
		slot:   99,
		shreds: newShredStoreFromMap(map[uint32]*Shred{0: {Slot: 99}}),
	}
	if !a.HasIncompletePreviousSlot(100) {
		t.Fatal("incomplete previous slot missing tail shred should trigger wakeup")
	}
	a.slots[99].haveLast = true
	if a.HasIncompletePreviousSlot(100) {
		t.Fatal("previous slot with tail shred does not need tail wakeup")
	}
	a.slots[99].haveLast = false
	a.slots[99].completing = true
	if a.HasIncompletePreviousSlot(100) {
		t.Fatal("completing previous slot must not trigger wakeup")
	}
}
