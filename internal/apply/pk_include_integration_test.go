//go:build integration

package apply_test

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/apply"
)

func setupPKIncludeDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.inc (
		id int,
		payload text,
		extra text,
		PRIMARY KEY (id) INCLUDE (payload)
	)`)
	registerTable(t, pool, "app.inc", "trading", "id")
	return pool
}

// TestApply_PKIncludeCols verifies that INCLUDE columns on a primary key index
// are not treated as key columns during upsert, update, or delete on either
// apply path.
func TestApply_PKIncludeCols(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupPKIncludeDB(t)
			a := advApplier(t, pool, p.force)

			// 1. INSERT batch (previously failed with SQLSTATE 42P10 because ON
			// CONFLICT listed the INCLUDE column).
			advMustApply(t, a,
				advI("app.inc", `{"id":1}`, `{"id":1,"payload":"v1","extra":"e1"}`),
				advI("app.inc", `{"id":2}`, `{"id":2,"payload":"v2","extra":"e2"}`),
				advI("app.inc", `{"id":3}`, `{"id":3,"payload":null,"extra":"e3"}`),
			)
			wantPath := "fast"
			if p.force {
				wantPath = "sequential"
			}
			if got := a.LastPath(); got != wantPath {
				t.Fatalf("LastPath = %q, want %q", got, wantPath)
			}

			// 2. UPDATE batch: verify the INCLUDE column (payload) IS updated,
			// both alongside another column and when it is the only changed column.
			advMustApply(t, a,
				advU("app.inc", `{"id":1}`, `{"id":1,"payload":"v1-updated","extra":"e1-updated"}`),
				advU("app.inc", `{"id":2}`, `{"id":2,"payload":"v2-inc-only","extra":"e2"}`),
			)
			if got := advScalar(t, pool, `SELECT payload || '|' || extra FROM app.inc WHERE id = 1`); got != "v1-updated|e1-updated" {
				t.Fatalf("row 1 after update = %q, want %q", got, "v1-updated|e1-updated")
			}
			if got := advScalar(t, pool, `SELECT payload || '|' || extra FROM app.inc WHERE id = 2`); got != "v2-inc-only|e2" {
				t.Fatalf("row 2 after INCLUDE-only update = %q, want %q", got, "v2-inc-only|e2")
			}

			// 3. Mixed INSERT + UPDATE + DELETE batch.
			advMustApply(t, a,
				advI("app.inc", `{"id":4}`, `{"id":4,"payload":"v4","extra":"e4"}`),
				advU("app.inc", `{"id":1}`, `{"id":1,"payload":"v1-mixed","extra":"e1-updated"}`),
				advD("app.inc", `{"id":2}`, `{"id":2,"payload":"v2-inc-only","extra":"e2"}`),
			)
			if got := advScalar(t, pool, `SELECT payload FROM app.inc WHERE id = 1`); got != "v1-mixed" {
				t.Fatalf("row 1 payload after mixed batch = %q, want %q", got, "v1-mixed")
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM app.inc WHERE id = 2`); got != 0 {
				t.Fatalf("row 2 count after mixed delete = %d, want 0", got)
			}
			if got := advScalar(t, pool, `SELECT payload FROM app.inc WHERE id = 4`); got != "v4" {
				t.Fatalf("row 4 payload = %q, want %q", got, "v4")
			}

			// 4. DELETE-only batch removing both a non-NULL and NULL INCLUDE row.
			advMustApply(t, a,
				advD("app.inc", `{"id":1}`, `{"id":1,"payload":"v1-mixed","extra":"e1-updated"}`),
				advD("app.inc", `{"id":3}`, `{"id":3,"payload":null,"extra":"e3"}`),
			)
			if got := mustCount(t, pool, `SELECT count(*) FROM app.inc`); got != 1 {
				t.Fatalf("remaining rows after delete-only batch = %d, want 1", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM app.inc WHERE id = 4`); got != 1 {
				t.Fatalf("row 4 missing after delete-only batch")
			}
		})
	}
}

// TestApply_PKIncludeCols_DeleteOnlySilentDrop seeds rows directly via SQL and
// applies a DELETE-only batch so the silent 0-row delete bug is exercised
// independently of upsert.
func TestApply_PKIncludeCols_DeleteOnlySilentDrop(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupPKIncludeDB(t)
			mustExec(t, pool, `INSERT INTO app.inc (id, payload, extra) VALUES (1, 'p1', 'e1'), (2, NULL, 'e2')`)
			a := advApplier(t, pool, p.force)

			advMustApply(t, a,
				advD("app.inc", `{"id":1}`, `{"id":1,"payload":"p1","extra":"e1"}`),
				advD("app.inc", `{"id":2}`, `{"id":2,"payload":null,"extra":"e2"}`),
			)
			if got := mustCount(t, pool, `SELECT count(*) FROM app.inc`); got != 0 {
				t.Fatalf("rows left after DELETE-only batch = %d, want 0", got)
			}
		})
	}
}

// TestApply_PKIncludeCols_LWWAndRelay exercises LWW conflict resolution and hub
// relay on a table with a PRIMARY KEY (...) INCLUDE (...) index.
func TestApply_PKIncludeCols_LWWAndRelay(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.inc_lww (
				id int,
				payload text,
				extra text,
				updated_at timestamptz NOT NULL,
				updated_by text NOT NULL,
				PRIMARY KEY (id) INCLUDE (payload)
			)`)
			registerTable(t, pool, "app.inc_lww", "trading", "id")
			mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww) VALUES ('app.inc_lww', 'store', 'hub', true)`)
			mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww) VALUES ('app.inc_lww', 'store', 'store', true)`)

			a := newApplier(t, pool, func(o *apply.Options) {
				o.Relay = true
				o.ForceSequential = p.force
			})

			// Initial insert from store1.
			advMustApply(t, a, batchRow{
				c: 1, seq: 1, origin: "store1", table: "app.inc_lww", op: "I",
				pk:  `{"id":1}`,
				row: `{"id":1,"payload":"s1","extra":"e1","updated_at":"2026-02-01T00:00:00Z","updated_by":"store1"}`,
			})
			if got := advScalar(t, pool, `SELECT payload || '|' || extra FROM app.inc_lww WHERE id = 1`); got != "s1|e1" {
				t.Fatalf("after insert = %q, want %q", got, "s1|e1")
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.inc_lww' AND origin = 'store1' AND row_data->>'payload' = 's1'`); got != 1 {
				t.Fatalf("relayed insert count = %d, want 1", got)
			}

			// Newer update from store2 wins and must update the INCLUDE column.
			advMustApply(t, a, batchRow{
				c: 1, seq: 1, origin: "store2", table: "app.inc_lww", op: "U",
				pk:  `{"id":1}`,
				row: `{"id":1,"payload":"s2-inc","extra":"e2","updated_at":"2026-03-01T00:00:00Z","updated_by":"store2"}`,
			})
			if got := advScalar(t, pool, `SELECT payload || '|' || extra FROM app.inc_lww WHERE id = 1`); got != "s2-inc|e2" {
				t.Fatalf("after incoming_won = %q, want %q", got, "s2-inc|e2")
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_conflict_log WHERE table_name = 'app.inc_lww' AND decision = 'incoming_won'`); got != 1 {
				t.Fatalf("incoming_won conflicts = %d, want 1", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.inc_lww' AND origin = 'store2' AND row_data->>'payload' = 's2-inc'`); got != 1 {
				t.Fatalf("relayed incoming_won count = %d, want 1", got)
			}

			// Stale update from store1 loses; hub keeps s2-inc and relays hub winner.
			advMustApply(t, a, batchRow{
				c: 1, seq: 1, origin: "store1", table: "app.inc_lww", op: "U",
				pk:  `{"id":1}`,
				row: `{"id":1,"payload":"s1-stale","extra":"e1-stale","updated_at":"2026-01-01T00:00:00Z","updated_by":"store1"}`,
			})
			if got := advScalar(t, pool, `SELECT payload || '|' || extra FROM app.inc_lww WHERE id = 1`); got != "s2-inc|e2" {
				t.Fatalf("after local_won = %q, want %q", got, "s2-inc|e2")
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_conflict_log WHERE table_name = 'app.inc_lww' AND decision = 'local_won'`); got != 1 {
				t.Fatalf("local_won conflicts = %d, want 1", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.inc_lww' AND origin = 'hub' AND row_data->>'payload' = 's2-inc'`); got != 1 {
				t.Fatalf("relayed hub winner count = %d, want 1", got)
			}
		})
	}
}

// TestApply_PKIncludeCols_NonLWWRelay verifies non-LWW relay (insert, update of
// INCLUDE column, and delete) on a PRIMARY KEY (...) INCLUDE (...) table.
func TestApply_PKIncludeCols_NonLWWRelay(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupPKIncludeDB(t)
			mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww) VALUES ('app.inc', 'store', 'store', false)`)
			a := newApplier(t, pool, func(o *apply.Options) {
				o.Relay = true
				o.ForceSequential = p.force
			})

			advMustApply(t, a, batchRow{
				c: 1, seq: 1, origin: "store1", table: "app.inc", op: "I",
				pk: `{"id":1}`, row: `{"id":1,"payload":"p1","extra":"e1"}`,
			})
			advMustApply(t, a, batchRow{
				c: 1, seq: 1, origin: "store1", table: "app.inc", op: "U",
				pk: `{"id":1}`, row: `{"id":1,"payload":"p2","extra":"e1"}`,
			})
			advMustApply(t, a, batchRow{
				c: 1, seq: 1, origin: "store1", table: "app.inc", op: "D",
				pk: `{"id":1}`, row: `{"id":1,"payload":"p2","extra":"e1"}`,
			})

			if got := mustCount(t, pool, `SELECT count(*) FROM app.inc`); got != 0 {
				t.Fatalf("rows left after relayed delete = %d, want 0", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.inc' AND origin = 'store1'`); got != 3 {
				t.Fatalf("relayed outbox rows = %d, want 3", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.inc' AND op = 'U' AND row_data->>'payload' = 'p2'`); got != 1 {
				t.Fatalf("relayed update with updated INCLUDE column = %d, want 1", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.inc' AND op = 'D' AND pk = '{"id":1}'::jsonb`); got != 1 {
				t.Fatalf("relayed delete count = %d, want 1", got)
			}
		})
	}
}
