package load

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"hubsync/internal/clock"
)

type fakeReleaser struct {
	mu    sync.Mutex
	calls int
	done  chan struct{}
}

func (f *fakeReleaser) Release(context.Context) {
	f.mu.Lock()
	f.calls++
	if f.done != nil {
		select {
		case <-f.done:
		default:
			close(f.done)
		}
	}
	f.mu.Unlock()
}

func (f *fakeReleaser) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func TestTLOAD_Registry_TTLReleaseWithFakeClock(t *testing.T) {
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)}
	r := NewRegistry(RegistryOptions{
		Clock: clk,
		TTL:   30 * time.Minute,
		NewID: func() (string, error) { return "load-1", nil },
		// Use a short sweep interval; the janitor goroutine runs in real time
		// and checks the injected fake clock.
		SweepInterval: 5 * time.Millisecond,
	})
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.Run(runCtx)
	rel := &fakeReleaser{}
	s, err := r.Begin(context.Background(), BeginSpec{
		NodeID: "store1", Snapshot: "00000003-0000000A-1",
		Channels: map[string]int64{"catalog": 7},
		Tables:   map[string]string{"public.product": ""},
	}, rel)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if s.ID != "load-1" || !s.ExpiresAt.Equal(clk.Now().Add(30*time.Minute)) {
		t.Fatalf("session = %+v", s)
	}
	if got, err := r.Lookup(context.Background(), "load-1", "store1"); err != nil || got != s {
		t.Fatalf("Lookup = %v, %v", got, err)
	}

	// Advance past the TTL and let the janitor release it.
	clk.Advance(31 * time.Minute)
	deadline := time.Now().Add(2 * time.Second)
	for rel.count() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if rel.count() != 1 {
		t.Fatalf("release calls = %d, want 1", rel.count())
	}
	if _, err := r.Lookup(context.Background(), "load-1", "store1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Lookup after TTL err = %v, want ErrNotFound", err)
	}
	// Sweeping again never releases twice.
	r.Sweep(context.Background())
	if rel.count() != 1 {
		t.Fatalf("release calls after second sweep = %d, want 1", rel.count())
	}
}

func TestTLOAD_Registry_MaxConcurrentLoads(t *testing.T) {
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)}
	ids := []string{"l1", "l2", "l3", "l4"}
	next := 0
	r := NewRegistry(RegistryOptions{
		Clock: clk, TTL: time.Minute, MaxConcurrent: 2,
		NewID: func() (string, error) { id := ids[next]; next++; return id, nil },
	})
	spec := func(node string) BeginSpec {
		return BeginSpec{NodeID: node, Snapshot: "00000003-0000000A-1", Channels: map[string]int64{}, Tables: map[string]string{}}
	}
	r1 := &fakeReleaser{}
	if _, err := r.Begin(context.Background(), spec("store1"), r1); err != nil {
		t.Fatalf("begin store1: %v", err)
	}
	r2 := &fakeReleaser{}
	if _, err := r.Begin(context.Background(), spec("store2"), r2); err != nil {
		t.Fatalf("begin store2: %v", err)
	}
	if _, err := r.Begin(context.Background(), spec("store3"), &fakeReleaser{}); !errors.Is(err, ErrBusy) {
		t.Fatalf("third begin err = %v, want ErrBusy", err)
	}
	if err := r.Complete(context.Background(), "l1", "store1"); err != nil {
		t.Fatalf("Complete l1: %v", err)
	}
	if r1.count() != 1 {
		t.Fatalf("complete release calls = %d, want 1", r1.count())
	}
	if _, err := r.Begin(context.Background(), spec("store3"), &fakeReleaser{}); err != nil {
		t.Fatalf("begin after complete: %v", err)
	}
}

func TestTLOAD_Registry_ReplaceSameNodeReleasesOld(t *testing.T) {
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)}
	ids := []string{"old", "new"}
	next := 0
	r := NewRegistry(RegistryOptions{
		Clock: clk, TTL: time.Minute, MaxConcurrent: 1,
		NewID: func() (string, error) { id := ids[next]; next++; return id, nil },
	})
	spec := BeginSpec{NodeID: "store1", Snapshot: "00000003-0000000A-1", Channels: map[string]int64{}, Tables: map[string]string{}}
	oldRel := &fakeReleaser{}
	if _, err := r.Begin(context.Background(), spec, oldRel); err != nil {
		t.Fatalf("begin old: %v", err)
	}
	newRel := &fakeReleaser{}
	if _, err := r.Begin(context.Background(), spec, newRel); err != nil {
		t.Fatalf("begin new: %v", err)
	}
	if oldRel.count() != 1 {
		t.Fatalf("old release calls = %d, want 1", oldRel.count())
	}
	if _, err := r.Lookup(context.Background(), "old", "store1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("old Lookup err = %v, want ErrNotFound", err)
	}
	if _, err := r.Lookup(context.Background(), "new", "store1"); err != nil {
		t.Fatalf("new Lookup err = %v", err)
	}
	if newRel.count() != 0 {
		t.Fatalf("new premature release = %d", newRel.count())
	}
}

func TestTLOAD_Registry_FinishIdempotencyWindow(t *testing.T) {
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)}
	r := NewRegistry(RegistryOptions{
		Clock: clk, TTL: time.Hour,
		NewID: func() (string, error) { return "l1", nil },
	})
	rel := &fakeReleaser{}
	if _, err := r.Begin(context.Background(), BeginSpec{NodeID: "store1", Snapshot: "A", Channels: map[string]int64{}, Tables: map[string]string{}}, rel); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := r.Complete(context.Background(), "l1", "store1"); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if !r.Finished("l1", "store1") {
		t.Fatal("Finished within retention = false")
	}
	if r.Finished("l1", "store2") {
		t.Fatal("Finished matched wrong node")
	}
	if err := r.Complete(context.Background(), "l1", "store1"); err != nil {
		t.Fatalf("second Complete: %v", err)
	}
	if rel.count() != 1 {
		t.Fatalf("release calls = %d, want 1", rel.count())
	}
	clk.Advance(61 * time.Second)
	if r.Finished("l1", "store1") {
		t.Fatal("Finished after retention = true")
	}
	if err := r.Complete(context.Background(), "l1", "store1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Complete after retention err = %v, want ErrNotFound", err)
	}
}

func TestTLOAD_Registry_AbortReleasesWithoutMarkingFinished(t *testing.T) {
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)}
	r := NewRegistry(RegistryOptions{
		Clock: clk, TTL: time.Hour, MaxConcurrent: 1,
		NewID: func() (string, error) { return "l1", nil },
	})
	rel := &fakeReleaser{}
	if _, err := r.Begin(context.Background(), BeginSpec{
		NodeID: "store1", Snapshot: "A", Channels: map[string]int64{}, Tables: map[string]string{},
	}, rel); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	// Wrong node must not abort store1's session.
	r.Abort(context.Background(), "l1", "store2")
	if rel.count() != 0 {
		t.Fatalf("wrong-node Abort released session")
	}
	r.Abort(context.Background(), "l1", "store1")
	if rel.count() != 1 {
		t.Fatalf("Abort release calls = %d, want 1", rel.count())
	}
	if r.Finished("l1", "store1") {
		t.Fatal("Aborted load must not be marked Finished")
	}
	if _, err := r.Lookup(context.Background(), "l1", "store1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Lookup after Abort err = %v, want ErrNotFound", err)
	}
	// Repeated Abort is a safe no-op.
	r.Abort(context.Background(), "l1", "store1")
	if rel.count() != 1 {
		t.Fatalf("second Abort release calls = %d, want 1", rel.count())
	}
}

func TestTLOAD_Registry_FinishSerializesConcurrentCalls(t *testing.T) {
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)}
	r := NewRegistry(RegistryOptions{
		Clock: clk, TTL: time.Hour,
		NewID: func() (string, error) { return "l1", nil },
	})
	rel := &fakeReleaser{}
	if _, err := r.Begin(context.Background(), BeginSpec{
		NodeID: "store1", Snapshot: "A", Channels: map[string]int64{"catalog": 5}, Tables: map[string]string{},
	}, rel); err != nil {
		t.Fatalf("Begin: %v", err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var calls int
	var mu sync.Mutex
	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			errs[idx] = r.Finish(context.Background(), "l1", "store1", func(s *Session) error {
				mu.Lock()
				calls++
				first := calls == 1
				mu.Unlock()
				if first {
					close(entered)
					<-release
				}
				return nil
			})
		}(i)
	}
	<-entered
	close(release)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("Finish[%d] err = %v, want nil", i, err)
		}
	}
	if calls != 1 {
		t.Fatalf("fn called %d times, want 1", calls)
	}
	if rel.count() != 1 {
		t.Fatalf("release calls = %d, want 1", rel.count())
	}
	if !r.Finished("l1", "store1") {
		t.Fatal("Finished = false after Finish")
	}
}

func TestTLOAD_SnapshotIDValidation(t *testing.T) {
	valid := []string{"00000003-0000000A-1", "A", "0-9-F"}
	for _, s := range valid {
		if !ValidSnapshotID(s) {
			t.Errorf("ValidSnapshotID(%q) = false, want true", s)
		}
	}
	bad := []string{
		"", "'", "00000003-0000000A-1'; DROP TABLE hs_node; --",
		"00000003-0000000a-1", "00 00", "00;00", "00\n",
	}
	for _, s := range bad {
		if ValidSnapshotID(s) {
			t.Errorf("ValidSnapshotID(%q) = true, want false", s)
		}
	}
}

func TestTLOAD_RewriteFilterTokens(t *testing.T) {
	cases := []struct {
		name, expr, target, want string
		wantErr                  bool
	}{
		{"plain target", "o.row_data->>'store_id' = :target", "store1", "o.row_data->>'store_id' = 'store1'", false},
		{"cast target", "(o.row_data->>'store_id')::text = :target::text", "store1", "(o.row_data->>'store_id')::text = 'store1'::text", false},
		{"literal untouched", "o.row_data->>'x' = ':target' AND o.row_data->>'store_id' = :target", "store1", "o.row_data->>'x' = ':target' AND o.row_data->>'store_id' = 'store1'", false},
		{"quote escaped", "o.row_data->>'s' = :target", "store'1", "o.row_data->>'s' = 'store''1'", false},
		{"unknown param", "o.row_data->>'x' = :other", "store1", "", true},
		{"malicious filter", "o.row_data->>'x' = :target; DROP TABLE x", "store1", "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := RewriteFilter(tc.expr, tc.target)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("RewriteFilter accepted %q", tc.expr)
				}
				return
			}
			if err != nil {
				t.Fatalf("RewriteFilter: %v", err)
			}
			if got != tc.want {
				t.Fatalf("got  %s\nwant %s", got, tc.want)
			}
		})
	}
}

func TestTLOAD_NewRandomID(t *testing.T) {
	id, err := NewRandomID()
	if err != nil {
		t.Fatalf("NewRandomID: %v", err)
	}
	if len(id) != 32 || strings.Trim(id, "0123456789abcdef") != "" {
		t.Fatalf("id = %q, want 32 lowercase hex chars", id)
	}
}

func TestTLOAD_Session_TryAcquireStream(t *testing.T) {
	var nilSess *Session
	if rel, ok := nilSess.TryAcquireStream(); ok || rel != nil {
		t.Fatalf("nil session TryAcquireStream() = (rel!=nil:%t, %t), want (false, false)", rel != nil, ok)
	}

	s := &Session{ID: "load-1", NodeID: "store1"}
	rel1, ok := s.TryAcquireStream()
	if !ok || rel1 == nil {
		t.Fatalf("first TryAcquireStream() failed")
	}
	if rel2, ok := s.TryAcquireStream(); ok || rel2 != nil {
		t.Fatalf("second concurrent TryAcquireStream() = (rel!=nil:%t, %t), want (false, false)", rel2 != nil, ok)
	}

	rel1()
	rel3, ok := s.TryAcquireStream()
	if !ok || rel3 == nil {
		t.Fatalf("TryAcquireStream() after release failed")
	}
	// Repeating rel1 must be a no-op and must not release rel3's slot.
	rel1()
	if rel4, ok := s.TryAcquireStream(); ok || rel4 != nil {
		t.Fatalf("TryAcquireStream() succeeded after duplicate rel1(); got (rel!=nil:%t, %t)", rel4 != nil, ok)
	}
	rel3()
	rel3()

	// Concurrent stress test: at most one goroutine may hold the stream slot.
	var (
		mu       sync.Mutex
		active   int
		maxSeen  int
		acquired int
		wg       sync.WaitGroup
	)
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				rel, ok := s.TryAcquireStream()
				if !ok {
					continue
				}
				mu.Lock()
				active++
				acquired++
				if active > maxSeen {
					maxSeen = active
				}
				mu.Unlock()
				time.Sleep(time.Microsecond)
				mu.Lock()
				active--
				mu.Unlock()
				rel()
				rel()
			}
		}()
	}
	wg.Wait()
	if maxSeen != 1 {
		t.Fatalf("max concurrent stream holders = %d, want 1", maxSeen)
	}
	if acquired == 0 {
		t.Fatal("expected at least one goroutine to acquire stream")
	}
}
