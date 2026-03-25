// Package ttl provides a hierarchical timing wheel for scheduling key expirations.
//
// The wheel offers O(1) insert, cancel, and fire operations — substantially better
// than a heap-based approach (O(log n)) for workloads with many concurrent TTLs.
//
// Architecture: two-level wheel.
//   - Level 0: 256 slots, each slot covers 10ms → full range = 2560ms
//   - Level 1: 256 slots, each slot covers 2560ms → full range ≈ 655s (~10min)
//
// Entries with expiry > wheel range are stored in an overflow min-heap and
// migrated into the wheel as the current time catches up.
package ttl

import (
	"container/heap"
	"sync"
	"time"
)

const (
	level0Slots    = 256
	level1Slots    = 256
	level0Duration = 10 * time.Millisecond
	level1Duration = level0Duration * level0Slots // 2560ms per slot
	totalRange     = level1Duration * level1Slots // ≈ 655s
)

// ExpireFunc is called when a key's TTL fires. It is invoked from the wheel's
// internal goroutine; implementations must not block.
type ExpireFunc func(key string)

// entry is an internal wheel slot item.
type entry struct {
	key      string
	expireAt time.Time
	// Generation counter to cheaply invalidate cancelled entries.
	gen uint64
}

// overflowItem is stored in the overflow heap for far-future expirations.
type overflowItem struct {
	key      string
	expireAt time.Time
	gen      uint64
	index    int // heap index, maintained by heap.Interface
}

type overflowHeap []*overflowItem

func (h overflowHeap) Len() int            { return len(h) }
func (h overflowHeap) Less(i, j int) bool  { return h[i].expireAt.Before(h[j].expireAt) }
func (h overflowHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i]; h[i].index = i; h[j].index = j }
func (h *overflowHeap) Push(x any)         { e := x.(*overflowItem); e.index = len(*h); *h = append(*h, e) }
func (h *overflowHeap) Pop() any           { old := *h; n := len(old); e := old[n-1]; old[n-1] = nil; *h = old[:n-1]; return e }

// Wheel is a concurrency-safe hierarchical timing wheel.
type Wheel struct {
	mu       sync.Mutex
	level0   [level0Slots][]entry
	level1   [level1Slots][]entry
	overflow overflowHeap
	// gens tracks the current generation for each key (for cancellation).
	gens     map[string]uint64
	tick     *time.Ticker
	start    time.Time
	onExpire ExpireFunc
	done     chan struct{}
}

// NewWheel creates a Wheel that calls onExpire when a key's TTL fires.
// Call Start() to begin ticking.
func NewWheel(onExpire ExpireFunc) *Wheel {
	w := &Wheel{
		gens:     make(map[string]uint64),
		onExpire: onExpire,
		done:     make(chan struct{}),
		start:    time.Now(),
	}
	heap.Init(&w.overflow)
	return w
}

// Start begins the wheel's background tick goroutine. Call Stop to shut it down.
func (w *Wheel) Start() {
	w.tick = time.NewTicker(level0Duration)
	go w.run()
}

// Stop halts the wheel's background goroutine. Any pending expirations are dropped.
func (w *Wheel) Stop() {
	if w.tick != nil {
		w.tick.Stop()
	}
	close(w.done)
}

// Set schedules key to expire after d. If key already has a pending TTL it is
// cancelled and replaced. A zero or negative d is a no-op.
func (w *Wheel) Set(key string, d time.Duration) {
	if d <= 0 {
		return
	}
	expireAt := time.Now().Add(d)
	w.mu.Lock()
	defer w.mu.Unlock()

	// Bump generation to invalidate any previous entry.
	w.gens[key]++
	gen := w.gens[key]

	e := entry{key: key, expireAt: expireAt, gen: gen}
	if d < totalRange {
		w.scheduleLocal(e, expireAt)
	} else {
		heap.Push(&w.overflow, &overflowItem{key: key, expireAt: expireAt, gen: gen})
	}
}

// Cancel removes any pending TTL for key. Subsequent fires for this key are ignored.
func (w *Wheel) Cancel(key string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	// Bumping the generation is enough — the entry stays in its slot but will
	// be skipped on fire because the gen no longer matches.
	w.gens[key]++
	delete(w.gens, key) // key has no expected TTL; free the map entry
}

// scheduleLocal places e into the appropriate level-0 or level-1 slot.
// Must be called with mu held.
func (w *Wheel) scheduleLocal(e entry, expireAt time.Time) {
	remaining := time.Until(expireAt)
	if remaining <= 0 {
		remaining = 1 // ensure at least one tick
	}
	if remaining < level1Duration {
		// Level 0: slot by remainder within 2560ms
		slot := (int(remaining/level0Duration) + 1) % level0Slots
		w.level0[slot] = append(w.level0[slot], e)
	} else {
		// Level 1: slot by remainder within 655s
		slot := (int(remaining/level1Duration) + 1) % level1Slots
		w.level1[slot] = append(w.level1[slot], e)
	}
}

// run is the main tick loop, executed in its own goroutine.
func (w *Wheel) run() {
	var tick0 int // current level-0 slot index

	for {
		select {
		case <-w.done:
			return
		case <-w.tick.C:
			w.mu.Lock()
			fired := w.level0[tick0]
			w.level0[tick0] = nil
			// On full level-0 rotation, cascade level-1.
			if tick0 == 0 {
				tick1 := int(time.Since(w.start)/level1Duration) % level1Slots
				cascade := w.level1[tick1]
				w.level1[tick1] = nil
				for _, e := range cascade {
					w.scheduleLocal(e, e.expireAt)
				}
			}
			// Drain overflow heap entries that are now within wheel range.
			now := time.Now()
			for w.overflow.Len() > 0 {
				top := w.overflow[0]
				if top.expireAt.Sub(now) < totalRange {
					heap.Pop(&w.overflow)
					e := entry{key: top.key, expireAt: top.expireAt, gen: top.gen}
					w.scheduleLocal(e, top.expireAt)
				} else {
					break
				}
			}
			currentGens := w.gens
			w.mu.Unlock()

			tick0 = (tick0 + 1) % level0Slots

			// Fire expired entries outside the lock to avoid contention.
			for _, e := range fired {
				if gen, ok := currentGens[e.key]; ok && gen == e.gen {
					w.onExpire(e.key)
				}
			}
		}
	}
}
