//go:build integration

package apply_test

import (
	"errors"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/apply"
	"hubsync/internal/wire"
)

func obsRows(t *testing.T, reg *prometheus.Registry, table, path string) float64 {
	t.Helper()
	return counterValue(t, reg, "hubsync_rows_applied_total",
		map[string]string{"channel": "trading", "table": table, "path": path})
}

func obsBatches(t *testing.T, reg *prometheus.Registry, result string) float64 {
	t.Helper()
	return counterValue(t, reg, "hubsync_batches_total",
		map[string]string{"channel": "trading", "direction": "applied", "result": result})
}

func obsDurationCount(t *testing.T, reg *prometheus.Registry) uint64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() == "hubsync_apply_duration_seconds" {
			for _, m := range mf.GetMetric() {
				return m.GetHistogram().GetSampleCount()
			}
		}
	}
	return 0
}

// TestObsSpecMetrics_RowsAppliedFastPath: rows_applied counts every row of the
// batch (not the collapsed count) on the fast path, and a duplicate delivery
// adds no rows.
func TestObsSpecMetrics_RowsAppliedFastPath(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.f1 (id int PRIMARY KEY, v text)`)
	mustExec(t, pool, `CREATE TABLE app.f2 (id int PRIMARY KEY, v text)`)
	registerTable(t, pool, "app.f1", "trading", "id")
	registerTable(t, pool, "app.f2", "trading", "id")
	reg := prometheus.NewRegistry()
	a := newApplier(t, pool, func(o *apply.Options) { o.Registry = reg })

	body := encodeBatch(t, header(batchID1, 0, 2, 2, 5),
		batchRow{c: 1, seq: 1, table: "app.f1", op: "I", pk: `{"id":1}`, row: `{"id":1,"v":"a"}`},
		batchRow{c: 1, seq: 2, table: "app.f1", op: "I", pk: `{"id":2}`, row: `{"id":2,"v":"b"}`},
		batchRow{c: 1, seq: 3, table: "app.f2", op: "I", pk: `{"id":1}`, row: `{"id":1,"v":"c"}`},
		batchRow{c: 2, seq: 1, table: "app.f1", op: "U", pk: `{"id":1}`, row: `{"id":1,"v":"a2"}`},
		batchRow{c: 2, seq: 2, table: "app.f2", op: "U", pk: `{"id":1}`, row: `{"id":1,"v":"c2"}`})
	if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
		t.Fatalf("apply = (%q, %v)", res, err)
	}
	if p := a.LastPath(); p != "fast" {
		t.Fatalf("LastPath = %q, want fast", p)
	}
	if got := obsRows(t, reg, "app.f1", "fast"); got != 3 {
		t.Errorf("rows_applied{app.f1,fast} = %v, want 3", got)
	}
	if got := obsRows(t, reg, "app.f2", "fast"); got != 2 {
		t.Errorf("rows_applied{app.f2,fast} = %v, want 2", got)
	}
	if got := obsRows(t, reg, "app.f1", "sequential") + obsRows(t, reg, "app.f2", "sequential"); got != 0 {
		t.Errorf("sequential rows = %v, want 0", got)
	}
	if got := obsBatches(t, reg, "applied"); got != 1 {
		t.Errorf("batches_total{applied} = %v, want 1", got)
	}

	// Same batch again: duplicate, no new rows.
	if res, err := applyBatch(t, a, body); err != nil || res != apply.Duplicate {
		t.Fatalf("second apply = (%q, %v), want duplicate", res, err)
	}
	if got := obsRows(t, reg, "app.f1", "fast"); got != 3 {
		t.Errorf("rows_applied{app.f1,fast} after duplicate = %v, want 3", got)
	}
	if got := obsBatches(t, reg, "duplicate"); got != 1 {
		t.Errorf("batches_total{duplicate} = %v, want 1", got)
	}
	if got := obsBatches(t, reg, "failed"); got != 0 {
		t.Errorf("batches_total{failed} = %v, want 0", got)
	}
	if got := obsDurationCount(t, reg); got != 2 {
		t.Errorf("duration observations = %d, want 2", got)
	}
}

// TestObsSpecMetrics_RowsAppliedSequentialAndFallback: forced sequential, a
// table with a secondary unique constraint inside a mixed batch, and the
// whole-batch fallback all count as path=sequential for the tables replayed
// sequentially; the fast table of the mixed batch stays fast.
func TestObsSpecMetrics_RowsAppliedSequentialAndFallback(t *testing.T) {
	t.Run("forced sequential", func(t *testing.T) {
		pool := setupDB(t)
		mustExec(t, pool, `CREATE TABLE app.s1 (id int PRIMARY KEY, v text)`)
		registerTable(t, pool, "app.s1", "trading", "id")
		reg := prometheus.NewRegistry()
		a := newApplier(t, pool, func(o *apply.Options) { o.Registry = reg; o.ForceSequential = true })
		body := encodeBatch(t, header(batchID1, 0, 1, 1, 3),
			batchRow{c: 1, seq: 1, table: "app.s1", op: "I", pk: `{"id":1}`, row: `{"id":1,"v":"a"}`},
			batchRow{c: 1, seq: 2, table: "app.s1", op: "I", pk: `{"id":2}`, row: `{"id":2,"v":"b"}`},
			batchRow{c: 1, seq: 3, table: "app.s1", op: "D", pk: `{"id":2}`, row: `{}`})
		if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
			t.Fatalf("apply = (%q, %v)", res, err)
		}
		if got := obsRows(t, reg, "app.s1", "sequential"); got != 3 {
			t.Errorf("rows_applied{app.s1,sequential} = %v, want 3", got)
		}
		if got := obsRows(t, reg, "app.s1", "fast"); got != 0 {
			t.Errorf("rows_applied{app.s1,fast} = %v, want 0", got)
		}
	})

	t.Run("mixed batch applies wholly sequential (D-028.1)", func(t *testing.T) {
		pool := setupDB(t)
		mustExec(t, pool, `CREATE TABLE app.mf (id int PRIMARY KEY, v text)`)
		mustExec(t, pool, `CREATE TABLE app.ms (id int PRIMARY KEY, code text NOT NULL UNIQUE)`)
		registerTable(t, pool, "app.mf", "trading", "id")
		registerTable(t, pool, "app.ms", "trading", "id")
		reg := prometheus.NewRegistry()
		a := newApplier(t, pool, func(o *apply.Options) { o.Registry = reg })
		body := encodeBatch(t, header(batchID1, 0, 1, 1, 3),
			batchRow{c: 1, seq: 1, table: "app.mf", op: "I", pk: `{"id":1}`, row: `{"id":1,"v":"a"}`},
			batchRow{c: 1, seq: 2, table: "app.ms", op: "I", pk: `{"id":1}`, row: `{"id":1,"code":"x"}`},
			batchRow{c: 1, seq: 3, table: "app.ms", op: "I", pk: `{"id":2}`, row: `{"id":2,"code":"y"}`})
		if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
			t.Fatalf("apply = (%q, %v)", res, err)
		}
		// D-028.1: one table needs the sequential path, so the whole batch is
		// applied sequentially and app.mf's row counts as sequential too.
		if got := obsRows(t, reg, "app.mf", "sequential"); got != 1 {
			t.Errorf("rows_applied{app.mf,sequential} = %v, want 1", got)
		}
		if got := obsRows(t, reg, "app.mf", "fast"); got != 0 {
			t.Errorf("rows_applied{app.mf,fast} = %v, want 0", got)
		}
		if got := obsRows(t, reg, "app.ms", "sequential"); got != 2 {
			t.Errorf("rows_applied{app.ms,sequential} = %v, want 2", got)
		}
	})

	t.Run("whole-batch fallback counts as sequential", func(t *testing.T) {
		pool := setupDB(t)
		mustExec(t, pool, `CREATE TABLE app.late (id int PRIMARY KEY, code text NOT NULL)`)
		registerTable(t, pool, "app.late", "trading", "id")
		reg := prometheus.NewRegistry()
		a := newApplier(t, pool, func(o *apply.Options) { o.Registry = reg })
		seed := encodeBatch(t, header(batchID1, 0, 1, 1, 2),
			batchRow{c: 1, seq: 1, table: "app.late", op: "I", pk: `{"id":1}`, row: `{"id":1,"code":"a"}`},
			batchRow{c: 1, seq: 2, table: "app.late", op: "I", pk: `{"id":2}`, row: `{"id":2,"code":"b"}`})
		if _, err := applyBatch(t, a, seed); err != nil {
			t.Fatalf("seed: %v", err)
		}
		mustExec(t, pool, `ALTER TABLE app.late ADD CONSTRAINT late_code_key UNIQUE (code)`)
		swap := encodeBatch(t, header(batchID2, 0, 2, 2, 3),
			batchRow{c: 1, seq: 1, table: "app.late", op: "U", pk: `{"id":1}`, row: `{"id":1,"code":"tmp"}`},
			batchRow{c: 1, seq: 2, table: "app.late", op: "U", pk: `{"id":2}`, row: `{"id":2,"code":"a"}`},
			batchRow{c: 2, seq: 1, table: "app.late", op: "U", pk: `{"id":1}`, row: `{"id":1,"code":"b"}`})
		if _, err := applyBatch(t, a, swap); err != nil {
			t.Fatalf("swap: %v", err)
		}
		if p := a.LastPath(); p != "fallback" {
			t.Fatalf("LastPath = %q, want fallback", p)
		}
		// Seed batch: 2 rows fast. Swap batch: 3 rows, replayed sequentially,
		// and the rolled-back fast attempt must not be counted.
		if got := obsRows(t, reg, "app.late", "fast"); got != 2 {
			t.Errorf("rows_applied{app.late,fast} = %v, want 2", got)
		}
		if got := obsRows(t, reg, "app.late", "sequential"); got != 3 {
			t.Errorf("rows_applied{app.late,sequential} = %v, want 3", got)
		}
	})
}

// TestObsSpecMetrics_FailedBatchCountsOnce: a batch that fails apply (NOT NULL
// violation, apply_failed) increments result=failed exactly once, adds no
// rows_applied (the transaction rolled back) and still observes the duration.
func TestObsSpecMetrics_FailedBatchCountsOnce(t *testing.T) {
	for _, forceSeq := range []bool{false, true} {
		name := "fast"
		if forceSeq {
			name = "sequential"
		}
		t.Run(name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.nn (id int PRIMARY KEY, v text NOT NULL)`)
			registerTable(t, pool, "app.nn", "trading", "id")
			reg := prometheus.NewRegistry()
			a := newApplier(t, pool, func(o *apply.Options) { o.Registry = reg; o.ForceSequential = forceSeq })
			body := encodeBatch(t, header(batchID1, 0, 1, 1, 2),
				batchRow{c: 1, seq: 1, table: "app.nn", op: "I", pk: `{"id":1}`, row: `{"id":1,"v":"ok"}`},
				batchRow{c: 1, seq: 2, table: "app.nn", op: "I", pk: `{"id":2}`, row: `{"id":2,"v":null}`})
			res, err := applyBatch(t, a, body)
			if !errors.Is(err, wire.ErrApplyFailed) {
				t.Fatalf("apply = (%q, %v), want apply_failed", res, err)
			}
			if got := obsBatches(t, reg, "failed"); got != 1 {
				t.Errorf("batches_total{failed} = %v, want exactly 1", got)
			}
			if got := obsBatches(t, reg, "applied") + obsBatches(t, reg, "duplicate"); got != 0 {
				t.Errorf("applied+duplicate = %v, want 0", got)
			}
			if got := obsRows(t, reg, "app.nn", "fast") + obsRows(t, reg, "app.nn", "sequential"); got != 0 {
				t.Errorf("rows_applied after failure = %v, want 0", got)
			}
			if got := obsDurationCount(t, reg); got != 1 {
				t.Errorf("duration observations = %d, want 1", got)
			}
		})
	}
}
