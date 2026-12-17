package feed

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/mlog"
)

// Module is the convenience interface for trusted in-process Go subscribers.
// The node runs each enabled module on its own goroutine and restarts its
// subscription from the last bank it finished, using FromSlot.
type Module interface {
	Name() string
	Options() Options
	Filters() map[string]Filter
	OnBatch(ctx context.Context, b *Batch) error
}

var (
	modulesMu      sync.Mutex
	registeredMods = make(map[string]Module)
)

// Register adds a compiled-in module (typically called from init()).
func Register(m Module) {
	if m == nil || m.Name() == "" {
		return
	}
	modulesMu.Lock()
	registeredMods[m.Name()] = m
	modulesMu.Unlock()
}

// RegisteredModule returns a registered module by name.
func RegisteredModule(name string) (Module, bool) {
	modulesMu.Lock()
	defer modulesMu.Unlock()
	m, ok := registeredMods[name]
	return m, ok
}

// RunModules validates and launches the named modules against hub until ctx ends.
func RunModules(ctx context.Context, hub *Hub, names []string) error {
	_, err := RunModulesWithWait(ctx, hub, names)
	return err
}

// RunModulesWithWait validates and launches the named modules and returns a
// wait function that blocks until all launched module loops exit.
func RunModulesWithWait(ctx context.Context, hub *Hub, names []string) (func(), error) {
	if len(names) == 0 {
		return func() {}, nil
	}
	mods := make([]Module, 0, len(names))
	seen := make(map[string]struct{}, len(names))
	modulesMu.Lock()
	for _, name := range names {
		if _, dup := seen[name]; dup {
			modulesMu.Unlock()
			return nil, fmt.Errorf("feed: duplicate module %q", name)
		}
		m, ok := registeredMods[name]
		if !ok {
			modulesMu.Unlock()
			return nil, fmt.Errorf("feed: unknown module %q", name)
		}
		seen[name] = struct{}{}
		mods = append(mods, m)
	}
	modulesMu.Unlock()

	var wg sync.WaitGroup
	wg.Add(len(mods))
	for _, m := range mods {
		mod := m
		go func() {
			defer wg.Done()
			runModuleLoop(ctx, hub, mod)
		}()
	}
	return wg.Wait, nil
}

func sleepModuleBackoff(ctx context.Context, backoff *time.Duration) bool {
	timer := time.NewTimer(*backoff)
	select {
	case <-ctx.Done():
		timer.Stop()
		return false
	case <-timer.C:
	}
	if *backoff < 2*time.Second {
		*backoff *= 2
		if *backoff > 2*time.Second {
			*backoff = 2 * time.Second
		}
	}
	return true
}

func runModuleLoop(ctx context.Context, hub *Hub, m Module) {
	opts := m.Options()
	var lastSlot uint64
	hasLast := false
	hasFloor := false
	var floorSlot uint64
	recovering := false
	backoff := 100 * time.Millisecond

	for {
		if ctx.Err() != nil {
			return
		}
		curOpts := opts
		var curFrom uint64
		if hasFloor {
			s := floorSlot
			curOpts.FromSlot = &s
			curFrom = s
		} else if hasLast {
			nextSlot := lastSlot + 1
			curOpts.FromSlot = &nextSlot
			curFrom = nextSlot
		} else if curOpts.FromSlot != nil {
			curFrom = *curOpts.FromSlot
		}
		sub, err := hub.Subscribe(ctx, "module:"+m.Name(), curOpts, m.Filters())
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, ErrHubClosed) {
				return
			}
			var oor *OutOfRangeError
			if recovering && (errors.As(err, &oor) || errors.Is(err, ErrSlowConsumer)) {
				if oor != nil && curOpts.FromSlot != nil && oor.FirstServableSlot > curFrom {
					floorSlot = oor.FirstServableSlot
					hasFloor = true
					if !sleepModuleBackoff(ctx, &backoff) {
						return
					}
					continue
				}
				// Fall back cleanly to live tip, clearing any stale initial opts.FromSlot.
				opts.FromSlot = nil
				recovering = false
				hasLast = false
				hasFloor = false
				if !sleepModuleBackoff(ctx, &backoff) {
					return
				}
				continue
			}
			mlog.Log.Errorf("feed module %s subscribe stopped: %v", m.Name(), err)
			return
		}
		recovering = false
		hasFloor = false
		backoff = 100 * time.Millisecond

		for b := range sub.C() {
			if err := m.OnBatch(ctx, b); err != nil {
				sub.Close()
				mlog.Log.Errorf("feed module %s stopped: %v", m.Name(), err)
				return
			}
			// Only advance the durable resume cursor on a completed/sealed initial
			// delivery; partial streaming batches (Streaming) and commitment/status
			// transitions (StatusOnly) must not skip the rest of the slot on restart.
			if !b.Streaming && !b.StatusOnly {
				if !hasLast || b.Bank.Slot > lastSlot {
					lastSlot = b.Bank.Slot
					hasLast = true
				}
			}
		}
		serr := sub.Err()
		if serr == nil || errors.Is(serr, ErrHubClosed) || ctx.Err() != nil {
			return
		}
		if !errors.Is(serr, ErrSlowConsumer) && !errors.Is(serr, ErrGap) && !errors.Is(serr, ErrOutOfRange) {
			mlog.Log.Errorf("feed module %s disconnected: %v", m.Name(), serr)
			return
		}
		recovering = true
		var oor *OutOfRangeError
		if errors.As(serr, &oor) {
			if oor.FirstServableSlot > 0 {
				floorSlot = oor.FirstServableSlot
				hasFloor = true
			} else {
				opts.FromSlot = nil
				hasLast = false
				hasFloor = false
			}
		}
		if hasFloor {
			mlog.Log.Warnf("feed module %s restarting from floor slot %d after: %v", m.Name(), floorSlot, serr)
		} else if hasLast {
			mlog.Log.Warnf("feed module %s restarting from slot %d after: %v", m.Name(), lastSlot+1, serr)
		} else {
			mlog.Log.Warnf("feed module %s restarting at live tip after: %v", m.Name(), serr)
		}
		if !sleepModuleBackoff(ctx, &backoff) {
			return
		}
	}
}
