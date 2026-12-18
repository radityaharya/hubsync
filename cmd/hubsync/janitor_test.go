package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/clock"
	"hubsync/internal/janitor"
	"hubsync/internal/metrics"
)

type fakeJanitorRunner struct {
	mu             sync.Mutex
	runOnceCalls   int
	runOnceErr     error
	partitionCount int
	partitionErr   error
	defaultRows    int64
	defaultErr     error
	result         janitor.Result
}

func (f *fakeJanitorRunner) RunOnce(_ context.Context) (janitor.Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runOnceCalls++
	if f.runOnceErr != nil {
		return janitor.Result{}, f.runOnceErr
	}
	return f.result, nil
}

func (f *fakeJanitorRunner) PartitionCount(_ context.Context) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.partitionCount, f.partitionErr
}

func (f *fakeJanitorRunner) DefaultPartitionRows(_ context.Context) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.defaultRows, f.defaultErr
}

func (f *fakeJanitorRunner) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.runOnceCalls
}

// blockingSleeper signals the first Sleep call and then waits for ctx.
type blockingSleeper struct {
	once  sync.Once
	slept chan struct{}
}

func (s *blockingSleeper) Sleep(ctx context.Context, _ time.Duration) error {
	s.once.Do(func() { close(s.slept) })
	<-ctx.Done()
	return ctx.Err()
}

// cancelAfterSleeper returns immediately from Sleep until the after-th call,
// then cancels the loop's context and signals done.
type cancelAfterSleeper struct {
	after  int
	cancel context.CancelFunc
	done   chan struct{}
	mu     sync.Mutex
	calls  int
}

func (s *cancelAfterSleeper) Sleep(ctx context.Context, _ time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	s.calls++
	now := s.calls
	s.mu.Unlock()
	if now >= s.after {
		s.cancel()
		close(s.done)
		return ctx.Err()
	}
	return nil
}

func gatherGauge(t *testing.T, reg *prometheus.Registry, name string) (float64, bool) {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			return m.GetGauge().GetValue(), true
		}
	}
	return 0, false
}

func TestJanitorWire_LoopStopsWithContextAndSetsMetrics(t *testing.T) {
	for _, tc := range []struct {
		name         string
		cancelParent bool
	}{
		{name: "parent context cancelled", cancelParent: true},
		{name: "stop function called", cancelParent: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			runner := &fakeJanitorRunner{partitionCount: 4, defaultRows: 1}
			sleeper := &blockingSleeper{slept: make(chan struct{})}
			reg := prometheus.NewRegistry()
			stop, err := startJanitorLoop(ctx, func() (janitorRunner, error) {
				return runner, nil
			}, time.Minute, sleeper, discardLogger(), reg)
			if err != nil {
				t.Fatalf("startJanitorLoop: %v", err)
			}

			select {
			case <-sleeper.slept:
			case <-time.After(2 * time.Second):
				t.Fatal("janitor loop did not reach its first sleep")
			}

			if tc.cancelParent {
				cancel()
			}
			done := make(chan struct{})
			go func() {
				stop()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("janitor loop did not stop")
			}

			if got := runner.calls(); got != 1 {
				t.Fatalf("RunOnce calls = %d, want 1", got)
			}
			if got, ok := gatherGauge(t, reg, "hubsync_outbox_partitions"); !ok || got != 4 {
				t.Errorf("hubsync_outbox_partitions = %v (present=%v), want 4", got, ok)
			}
			if got, ok := gatherGauge(t, reg, "hubsync_default_partition_rows"); !ok || got != 1 {
				t.Errorf("hubsync_default_partition_rows = %v (present=%v), want 1", got, ok)
			}
		})
	}
}

func TestJanitorWire_RunOnceErrorsDoNotStopLoop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runner := &fakeJanitorRunner{
		runOnceErr:     errors.New("boom"),
		partitionCount: 3,
		defaultRows:    0,
	}
	sleeper := &cancelAfterSleeper{after: 3, cancel: cancel, done: make(chan struct{})}
	reg := prometheus.NewRegistry()
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	stop, err := startJanitorLoop(ctx, func() (janitorRunner, error) {
		return runner, nil
	}, time.Minute, sleeper, logger, reg)
	if err != nil {
		t.Fatalf("startJanitorLoop: %v", err)
	}
	select {
	case <-sleeper.done:
	case <-time.After(2 * time.Second):
		t.Fatal("janitor loop did not complete three passes")
	}
	stop()

	if got := runner.calls(); got != 3 {
		t.Fatalf("RunOnce calls = %d, want 3 (errors must not stop the loop)", got)
	}
	if !strings.Contains(logs.String(), "pass failed") || !strings.Contains(logs.String(), "boom") {
		t.Fatalf("logs missing pass failure: %s", logs.String())
	}
	if got, ok := gatherGauge(t, reg, "hubsync_outbox_partitions"); !ok || got != 3 {
		t.Errorf("hubsync_outbox_partitions = %v (present=%v), want 3", got, ok)
	}
}

func TestJanitorWire_MetricsReuseExistingCollector(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reg := prometheus.NewRegistry()
	existingPartitions := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "hubsync_outbox_partitions",
		Help: "Number of attached daily outbox partitions.",
	})
	existingDefaultRows := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "hubsync_default_partition_rows",
		Help: "Rows in the DEFAULT partitions of hs_txn and hs_outbox; must be 0.",
	})
	reg.MustRegister(existingPartitions, existingDefaultRows)

	runner := &fakeJanitorRunner{partitionCount: 7, defaultRows: 5}
	sleeper := &blockingSleeper{slept: make(chan struct{})}
	stop, err := startJanitorLoop(ctx, func() (janitorRunner, error) {
		return runner, nil
	}, time.Minute, sleeper, discardLogger(), reg)
	if err != nil {
		t.Fatalf("startJanitorLoop with pre-registered gauges: %v", err)
	}
	select {
	case <-sleeper.slept:
	case <-time.After(2 * time.Second):
		t.Fatal("janitor loop did not reach its first sleep")
	}
	cancel()
	stop()

	if got, ok := gatherGauge(t, reg, "hubsync_outbox_partitions"); !ok || got != 7 {
		t.Errorf("hubsync_outbox_partitions = %v (present=%v), want 7", got, ok)
	}
	if got, ok := gatherGauge(t, reg, "hubsync_default_partition_rows"); !ok || got != 5 {
		t.Errorf("hubsync_default_partition_rows = %v (present=%v), want 5", got, ok)
	}
}

func TestJanitorWire_ProcessOptionsSetLocalGroup(t *testing.T) {
	tests := []struct {
		name     string
		group    string
		maxAge   time.Duration
		interval time.Duration
	}{
		{name: "hub", group: "hub", maxAge: 168 * time.Hour, interval: janitorInterval},
		{name: "agent", group: "store", maxAge: 0, interval: janitorInterval},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			opts := processJanitorOptions(nil, tc.group, tc.maxAge, discardLogger())
			if opts.LocalGroup != tc.group {
				t.Errorf("LocalGroup = %q, want %q", opts.LocalGroup, tc.group)
			}
			if opts.MaxOutboxAge != tc.maxAge {
				t.Errorf("MaxOutboxAge = %s, want %s", opts.MaxOutboxAge, tc.maxAge)
			}
			if opts.Interval != tc.interval {
				t.Errorf("Interval = %s, want %s", opts.Interval, tc.interval)
			}
		})
	}
}

func TestJanitorWire_LogsResultAndRetainedReasons(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	logJanitorResult(logger, janitor.Result{
		Created:      []string{"2026-01-01"},
		Repaired:     []string{"2026-01-02"},
		Dropped:      []string{"2025-12-30"},
		Cleaned:      map[string]int64{"hs_batch": 3, "hs_applied_batch": 5},
		OfflineNodes: []string{"store1"},
		Retained: map[string]string{
			"2026-01-02": "too_recent",
			"2026-01-03": "unacked:trading:store1",
		},
	})

	out := buf.String()
	for _, want := range []string{
		`"level":"INFO"`,
		`"dropped_days":1`,
		`"cleaned_rows":8`,
		`"offline_nodes":1`,
		`"level":"WARN"`,
		`"day":"2026-01-03"`,
		`"reason":"unacked:trading:store1"`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("logs missing %s:\n%s", want, out)
		}
	}
	if strings.Contains(out, "2026-01-02") {
		t.Errorf("logs mention too_recent day 2026-01-02:\n%s", out)
	}
}

// TestJanitorWire_HubCollectorAndJanitorDoNotCollide: the hub registry already
// carries metrics.HubCollector, which exports hubsync_outbox_partitions and
// hubsync_default_partition_rows. The hub must start its janitor without
// registering a second descriptor with the same name (a different help string
// makes Register fail, and the hub then refuses to start).
func TestJanitorWire_HubCollectorAndJanitorDoNotCollide(t *testing.T) {
	reg := prometheus.NewRegistry()
	if err := reg.Register(metrics.NewHubCollector(nil, nil, nil)); err != nil {
		t.Fatalf("register hub collector: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop, err := startJanitorLoop(ctx, func() (janitorRunner, error) {
		return &fakeJanitorRunner{}, nil
	}, time.Hour, clock.RealSleeper{}, discardLogger(), nil)
	if err != nil {
		t.Fatalf("startJanitorLoop with nil registry: %v", err)
	}
	stop()
	if _, err := registerJanitorMetrics(reg); err != nil {
		t.Fatalf("registerJanitorMetrics next to HubCollector: %v", err)
	}
}

func TestJanitorWire_PurgeBlockedReasonMetric(t *testing.T) {
	runner := &fakeJanitorRunner{
		result: janitor.Result{
			Retained: map[string]string{
				"2026-01-02": "too_recent",
				"2026-01-03": "unacked:trading:store1",
				"2026-01-04": "unacked:catalog:store2",
				"2026-01-05": "pg_stat_activity_incomplete",
			},
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reg := prometheus.NewRegistry()
	stop, err := startJanitorLoop(ctx, func() (janitorRunner, error) {
		return runner, nil
	}, time.Hour, &blockingSleeper{slept: make(chan struct{})}, discardLogger(), reg)
	if err != nil {
		t.Fatalf("startJanitorLoop: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		mfs, _ := reg.Gather()
		for _, mf := range mfs {
			if mf.GetName() == "hubsync_purge_blocked_reason" && len(mf.GetMetric()) > 0 {
				labels := map[string]bool{}
				for _, m := range mf.GetMetric() {
					for _, lp := range m.GetLabel() {
						if lp.GetName() == "reason" {
							labels[lp.GetValue()] = true
						}
					}
				}
				if labels["unacked"] && labels["pg_stat_activity_incomplete"] && !labels["too_recent"] && len(labels) == 2 {
					stop()
					return
				}
			}
		}
		if time.Now().After(deadline) {
			stop()
			t.Fatal("hubsync_purge_blocked_reason did not expose normalized reasons")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
