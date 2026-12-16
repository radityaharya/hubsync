package agent

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"hubsync/internal/apply"
	"hubsync/internal/wire"
)

func specBatchCounts(t *testing.T, a *Agent, direction string) map[string]float64 {
	t.Helper()
	out := map[string]float64{}
	for _, r := range []string{"applied", "duplicate", "failed"} {
		out[r] = counterValue(t, a.registry, "hubsync_batches_total",
			map[string]string{"channel": "trading", "direction": direction, "result": r})
	}
	return out
}

func wantSpecCounts(t *testing.T, got map[string]float64, applied, dup, failed float64) {
	t.Helper()
	if got["applied"] != applied || got["duplicate"] != dup || got["failed"] != failed {
		t.Errorf("hubsync_batches_total applied/duplicate/failed = %v/%v/%v, want %v/%v/%v",
			got["applied"], got["duplicate"], got["failed"], applied, dup, failed)
	}
}

// TestObsSpecMetrics_AgentPullReceived: the pull loop counts the final outcome
// of each received batch once.
func TestObsSpecMetrics_AgentPullReceived(t *testing.T) {
	t.Run("applied", func(t *testing.T) {
		hub := newPullTestHub(t, wire.EncZstd)
		hub.addBatch(t, pullHeader("trading", 0, 1), pullRowsFor(0, 1))
		a := newPullUnitAgent(t, hub.URL(), newFakePullApplier(nil))
		if _, err := a.PullChannel(context.Background(), "trading"); err != nil {
			t.Fatalf("PullChannel: %v", err)
		}
		wantSpecCounts(t, specBatchCounts(t, a, "received"), 1, 0, 0)
		wantSpecCounts(t, specBatchCounts(t, a, "sent"), 0, 0, 0)
	})
	t.Run("duplicate", func(t *testing.T) {
		hub := newPullTestHub(t, wire.EncZstd)
		hub.addBatch(t, pullHeader("trading", 0, 1), pullRowsFor(0, 1))
		ap := newFakePullApplier(nil)
		ap.setResult(apply.Duplicate)
		a := newPullUnitAgent(t, hub.URL(), ap)
		if _, err := a.PullChannel(context.Background(), "trading"); err != nil {
			t.Fatalf("PullChannel: %v", err)
		}
		wantSpecCounts(t, specBatchCounts(t, a, "received"), 0, 1, 0)
	})
	t.Run("failed exactly once", func(t *testing.T) {
		hub := newPullTestHub(t, wire.EncZstd)
		hub.addBatch(t, pullHeader("trading", 0, 1), pullRowsFor(0, 1))
		hub.mu.Lock()
		hub.ackResult = "failed"
		hub.mu.Unlock()
		ap := newFakePullApplier(nil)
		ap.setErr(fmt.Errorf("%w: constraint violated", wire.ErrApplyFailed))
		a := newPullUnitAgent(t, hub.URL(), ap)
		if _, err := a.PullChannel(context.Background(), "trading"); err == nil {
			t.Fatal("PullChannel error = nil, want apply failed")
		}
		wantSpecCounts(t, specBatchCounts(t, a, "received"), 0, 0, 1)
	})
	t.Run("blocked counts once as failed", func(t *testing.T) {
		hub := newPullTestHub(t, wire.EncZstd)
		hub.addBatch(t, pullHeader("trading", 0, 1), pullRowsFor(0, 1))
		hub.mu.Lock()
		hub.ackResult = "blocked"
		hub.mu.Unlock()
		ap := newFakePullApplier(nil)
		ap.setErr(fmt.Errorf("%w: constraint violated", wire.ErrApplyFailed))
		a := newPullUnitAgent(t, hub.URL(), ap)
		if _, err := a.PullChannel(context.Background(), "trading"); err == nil {
			t.Fatal("PullChannel error = nil, want blocked")
		}
		wantSpecCounts(t, specBatchCounts(t, a, "received"), 0, 0, 1)
	})
	t.Run("transient apply error not counted", func(t *testing.T) {
		hub := newPullTestHub(t, wire.EncZstd)
		hub.addBatch(t, pullHeader("trading", 0, 1), pullRowsFor(0, 1))
		ap := newFakePullApplier(nil)
		ap.setErr(fmt.Errorf("%w: db down", wire.ErrUnavailable))
		a := newPullUnitAgent(t, hub.URL(), ap)
		if _, err := a.PullChannel(context.Background(), "trading"); err == nil {
			t.Fatal("PullChannel error = nil, want transient error")
		}
		wantSpecCounts(t, specBatchCounts(t, a, "received"), 0, 0, 0)
	})
}

// TestObsSpecMetrics_AgentPushSent: the push loop counts final outcomes of
// batches it sent; retried, held and empty batches are not counted.
func TestObsSpecMetrics_AgentPushSent(t *testing.T) {
	cases := []struct {
		name                 string
		ok                   bool
		errKind              error
		applied, dup, failed float64
	}{
		{name: "200 counts applied", ok: true, applied: 1},
		{name: "422 apply_failed counts failed once", errKind: wire.ErrApplyFailed, failed: 1},
		{name: "400 bad_batch counts failed once", errKind: wire.ErrBadBatch, failed: 1},
		{name: "503 retry not counted", errKind: wire.ErrUnavailable},
		{name: "409 held not counted", errKind: wire.ErrSchemaMismatch},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := testBatch("trading", 0, 1)
			fc := newFakeCutter(&fakeBatch{batch: b, count: 1, rows: testRows(0, 1, 1)})
			hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
				if tc.ok {
					w.WriteHeader(http.StatusOK)
					return
				}
				wire.WriteError(w, wire.Errorf(tc.errKind, 0, "test"))
			})
			a, err := New(pushTestOptions(hub.URL(), fc))
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			_, _ = a.PushChannel(context.Background(), "trading")
			wantSpecCounts(t, specBatchCounts(t, a, "sent"), tc.applied, tc.dup, tc.failed)
			wantSpecCounts(t, specBatchCounts(t, a, "received"), 0, 0, 0)
		})
	}
	t.Run("empty batch not counted", func(t *testing.T) {
		b := testBatch("trading", 0, 1)
		fc := newFakeCutter(&fakeBatch{batch: b, count: 0})
		hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
			w.WriteHeader(http.StatusOK)
		})
		a, err := New(pushTestOptions(hub.URL(), fc))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if _, err := a.PushChannel(context.Background(), "trading"); err != nil {
			t.Fatalf("PushChannel: %v", err)
		}
		wantSpecCounts(t, specBatchCounts(t, a, "sent"), 0, 0, 0)
	})
}
