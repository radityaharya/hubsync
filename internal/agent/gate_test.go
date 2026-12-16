package agent

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hubsync/internal/clock"
)

func waitForGateWaiters(t *testing.T, g *gate, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		g.mu.Lock()
		n := len(g.waiters)
		g.mu.Unlock()
		if n == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("gate waiters = %d, want %d", n, want)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestGate_PriorityOrder(t *testing.T) {
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)}
	g := newGate(1, clk)
	ctx := context.Background()
	if err := g.acquire(ctx, 0); err != nil {
		t.Fatalf("acquire holder: %v", err)
	}

	type waiter struct {
		done chan struct{}
	}
	waiters := map[string]*waiter{}
	order := make(chan string, 3)
	start := func(name string, priority int) {
		w := &waiter{done: make(chan struct{})}
		waiters[name] = w
		go func() {
			if err := g.acquire(ctx, priority); err != nil {
				t.Errorf("acquire %s: %v", name, err)
				return
			}
			order <- name
			<-w.done
			g.release()
		}()
	}

	// Start in reverse priority order: grants must follow priority, not arrival.
	start("stocktake", 90)
	start("trading", 20)
	start("catalog", 10)
	waitForGateWaiters(t, g, 3)

	g.release()
	for _, want := range []string{"catalog", "trading", "stocktake"} {
		select {
		case got := <-order:
			if got != want {
				t.Fatalf("grant order: got %q, want %q", got, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for grant %q", want)
		}
		close(waiters[want].done)
	}
}

func TestGate_PromotionAfterWait(t *testing.T) {
	tests := []struct {
		name      string
		lowSince  time.Duration // when the low-priority waiter starts
		highSince time.Duration // when the high-priority waiter starts
		releaseAt time.Duration
		wantFirst string
	}{
		{
			name:      "promoted after 30s beats higher priority",
			lowSince:  0,
			highSince: 0,
			releaseAt: 31 * time.Second,
			wantFirst: "low",
		},
		{
			name:      "not promoted before 30s",
			lowSince:  0,
			highSince: 0,
			releaseAt: 29 * time.Second,
			wantFirst: "high",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			base := time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)
			clk := &clock.Fake{T: base}
			g := newGate(1, clk)
			ctx := context.Background()
			if err := g.acquire(ctx, 0); err != nil {
				t.Fatalf("acquire holder: %v", err)
			}

			type waiter struct {
				done chan struct{}
			}
			waiters := map[string]*waiter{}
			order := make(chan string, 2)
			start := func(name string, priority int) {
				w := &waiter{done: make(chan struct{})}
				waiters[name] = w
				go func() {
					if err := g.acquire(ctx, priority); err != nil {
						t.Errorf("acquire %s: %v", name, err)
						return
					}
					order <- name
					<-w.done
					g.release()
				}()
			}

			clk.Advance(tc.lowSince)
			start("low", 90)
			waitForGateWaiters(t, g, 1)
			clk.Advance(tc.highSince - tc.lowSince)
			start("high", 10)
			waitForGateWaiters(t, g, 2)
			clk.Advance(tc.releaseAt - tc.highSince)

			g.release()
			select {
			case got := <-order:
				if got != tc.wantFirst {
					t.Fatalf("first grant = %q, want %q", got, tc.wantFirst)
				}
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for first grant")
			}
			close(waiters[tc.wantFirst].done)

			second := "high"
			if tc.wantFirst == "high" {
				second = "low"
			}
			select {
			case got := <-order:
				if got != second {
					t.Fatalf("second grant = %q, want %q", got, second)
				}
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for second grant")
			}
			close(waiters[second].done)
		})
	}
}

func TestGate_CapacityAndCancel(t *testing.T) {
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)}
	g := newGate(2, clk)
	ctx := context.Background()
	if err := g.acquire(ctx, 1); err != nil {
		t.Fatalf("acquire 1: %v", err)
	}
	if err := g.acquire(ctx, 2); err != nil {
		t.Fatalf("acquire 2: %v", err)
	}

	waitCtx, cancel := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() { errCh <- g.acquire(waitCtx, 10) }()
	waitForGateWaiters(t, g, 1)

	select {
	case err := <-errCh:
		t.Fatalf("acquire returned while gate full: %v", err)
	default:
	}

	cancel()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled acquire error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled acquire did not return")
	}
	waitForGateWaiters(t, g, 0)

	g.release()
	g.release()
	if err := g.acquire(ctx, 5); err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
	g.release()
}

func TestGate_CapacityLimit(t *testing.T) {
	const capacity = 2
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)}
	g := newGate(capacity, clk)
	ctx := context.Background()

	var inUse, maxUse atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(priority int) {
			defer wg.Done()
			for j := 0; j < 3; j++ {
				if err := g.acquire(ctx, priority); err != nil {
					t.Errorf("acquire: %v", err)
					return
				}
				cur := inUse.Add(1)
				for {
					max := maxUse.Load()
					if cur <= max || maxUse.CompareAndSwap(max, cur) {
						break
					}
				}
				time.Sleep(time.Millisecond)
				inUse.Add(-1)
				g.release()
			}
		}(i)
	}
	wg.Wait()
	if got := maxUse.Load(); got > capacity {
		t.Errorf("max concurrent holders = %d, want <= %d", got, capacity)
	}
}
