package turbine

import (
	"sync/atomic"
	"unsafe"
)

// kernelShredDrops totals packets the kernel dropped on shred receive sockets
// because their buffers were full, across every socket this process opened.
var kernelShredDrops atomic.Uint64

// KernelShredDrops returns the process-wide total of kernel drops on shred
// receive sockets (Linux SO_RXQ_OVFL), zero where unsupported.
func KernelShredDrops() uint64 { return kernelShredDrops.Load() }

const (
	socketDropsSeen    uint64 = 1 << 32
	socketDropsWrapped uint64 = 1 << 33
)

// socketDrops follows one socket's cumulative drop counter and adds its
// growth to the process total across concurrent reader goroutines without
// mutex contention on the steady-state hot path.
type socketDrops struct {
	state atomic.Uint64 // low 32 bits: last uint32; bit 32: seen; bit 33: wrapped
}

func (d *socketDrops) observe(cumulative uint32) {
	for {
		cur := d.state.Load()
		if cur&socketDropsSeen == 0 {
			next := socketDropsSeen | uint64(cumulative)
			if d.state.CompareAndSwap(cur, next) {
				// Drops before the first packet we read still happened on our socket.
				if cumulative != 0 {
					kernelShredDrops.Add(uint64(cumulative))
				}
				return
			}
			continue
		}
		last := uint32(cur)
		delta := cumulative - last
		if delta == 0 {
			return
		}
		var next uint64
		if cumulative > last {
			// Before the first 2^32 wraparound, sk_drops starts at 0 and only
			// increments, so any value > last is strictly newer (even jumps >= 2^31).
			// After wraparound, a lagging concurrent reader can still deliver a
			// pre-wrap sample > last, so require a positive signed delta (< 2^31).
			if cur&socketDropsWrapped != 0 && int32(delta) <= 0 {
				return
			}
			next = (cur & (socketDropsSeen | socketDropsWrapped)) | uint64(cumulative)
		} else if int32(delta) > 0 {
			// cumulative < last with a forward modular distance < 2^31:
			// genuine uint32 wraparound rather than a stale out-of-order sample.
			next = socketDropsSeen | socketDropsWrapped | uint64(cumulative)
		} else {
			return
		}
		if d.state.CompareAndSwap(cur, next) {
			kernelShredDrops.Add(uint64(delta))
			return
		}
	}
}

func unsafePointer(b *byte) unsafe.Pointer { return unsafe.Pointer(b) }

// newestDataShredSlot is the highest slot of any data shred a receiver in this
// process has parsed from the network (not from the spool).
var newestDataShredSlot atomic.Uint64

func noteNewestDataShredSlot(slot uint64) {
	for {
		cur := newestDataShredSlot.Load()
		if slot <= cur || newestDataShredSlot.CompareAndSwap(cur, slot) {
			return
		}
	}
}

// NewestDataShredSlot returns the highest data shred slot received from the
// network by this process, zero before any.
func NewestDataShredSlot() uint64 { return newestDataShredSlot.Load() }
