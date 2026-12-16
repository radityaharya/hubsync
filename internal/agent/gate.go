package agent

import (
	"context"
	"sync"
	"time"

	"hubsync/internal/clock"
)

// gatePromotionWait is how long a waiter may wait before it is promoted ahead
// of higher-priority waiters. It prevents starvation of low-priority channels
// while a high-priority channel is busy.
const gatePromotionWait = 30 * time.Second

// gate is a priority-aware semaphore. Callers with a lower priority number are
// granted a slot first; waiters that have waited at least gatePromotionWait are
// promoted ahead of non-promoted waiters.
type gate struct {
	mu       sync.Mutex
	capacity int
	inUse    int
	waiters  []*gateWaiter
	clk      clock.Clock
}

type gateWaiter struct {
	priority int
	since    time.Time
	ready    chan struct{}
	granted  bool
}

func newGate(capacity int, clk clock.Clock) *gate {
	if capacity < 1 {
		capacity = 1
	}
	if clk == nil {
		clk = clock.Real{}
	}
	return &gate{capacity: capacity, clk: clk}
}

// acquire takes a slot, blocking until one is available or ctx ends. A lower
// priority number wins among waiters. It returns ctx.Err() if ctx ends before
// a slot is acquired.
func (g *gate) acquire(ctx context.Context, priority int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g.mu.Lock()
	if g.inUse < g.capacity && len(g.waiters) == 0 {
		g.inUse++
		g.mu.Unlock()
		return nil
	}
	w := &gateWaiter{
		priority: priority,
		since:    g.clk.Now(),
		ready:    make(chan struct{}),
	}
	g.waiters = append(g.waiters, w)
	g.mu.Unlock()

	select {
	case <-w.ready:
		if err := ctx.Err(); err != nil {
			g.release()
			return err
		}
		return nil
	case <-ctx.Done():
		g.mu.Lock()
		if w.granted {
			g.mu.Unlock()
			g.release()
			return ctx.Err()
		}
		g.removeLocked(w)
		g.mu.Unlock()
		return ctx.Err()
	}
}

// release returns a slot. Callers must hold a slot acquired with acquire.
func (g *gate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.inUse--
	g.grantLocked()
}

func (g *gate) removeLocked(w *gateWaiter) {
	for i, got := range g.waiters {
		if got == w {
			g.waiters = append(g.waiters[:i], g.waiters[i+1:]...)
			return
		}
	}
}

func (g *gate) grantLocked() {
	for g.inUse < g.capacity && len(g.waiters) > 0 {
		idx := g.pickLocked()
		w := g.waiters[idx]
		g.waiters = append(g.waiters[:idx], g.waiters[idx+1:]...)
		w.granted = true
		g.inUse++
		close(w.ready)
	}
}

func (g *gate) pickLocked() int {
	now := g.clk.Now()
	best := 0
	bestPromoted := g.promotedLocked(g.waiters[0], now)
	for i := 1; i < len(g.waiters); i++ {
		w := g.waiters[i]
		bw := g.waiters[best]
		wp := g.promotedLocked(w, now)
		if wp != bestPromoted {
			if wp {
				best = i
				bestPromoted = true
			}
			continue
		}
		if wp {
			if w.since.Before(bw.since) {
				best = i
			}
			continue
		}
		if w.priority < bw.priority ||
			(w.priority == bw.priority && w.since.Before(bw.since)) {
			best = i
		}
	}
	return best
}

func (g *gate) promotedLocked(w *gateWaiter, now time.Time) bool {
	return now.Sub(w.since) >= gatePromotionWait
}
