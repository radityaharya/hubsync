//go:build integration

package apply_test

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

func setupCascadePair(t *testing.T, kidUnique, parentUnique bool) *pgxpool.Pool {
	t.Helper()
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.par (id int PRIMARY KEY, code text, name text DEFAULT 'd')`)
	mustExec(t, pool, `CREATE TABLE app.kid (id int PRIMARY KEY, pid int NOT NULL
		REFERENCES app.par(id) ON DELETE CASCADE DEFERRABLE INITIALLY IMMEDIATE, val text, code text)`)
	if kidUnique {
		mustExec(t, pool, `ALTER TABLE app.kid ADD CONSTRAINT kid_code_key UNIQUE (code)`)
	}
	if parentUnique {
		mustExec(t, pool, `ALTER TABLE app.par ADD CONSTRAINT par_code_key UNIQUE (code)`)
	}
	registerTable(t, pool, "app.par", "trading", "id")
	registerTable(t, pool, "app.kid", "trading", "id")
	mustExec(t, pool, `INSERT INTO app.par (id, code) VALUES (1, 'p1')`)
	mustExec(t, pool, `INSERT INTO app.kid (id, pid, val, code) VALUES (1, 1, 'old', 'k1')`)
	return pool
}

// TestAdvOrder_ParentRecreatedAfterChildTableFirst is the regression for the
// per-table delete+upsert ordering. Spec section 8, "Apply transaction":
//
//	-- 1. deletes, per table, children before parents
//	-- 2. upserts, per table, parents before children
//
// i.e. ALL deletes of the batch run before ANY upsert. The origin transaction
// sequence is: delete child, delete parent (commit 1); re-create the parent and
// the child (commit 2). The child table is staged first, so a per-table
// "delete then upsert" re-creates the child and then deletes the parent, whose
// ON DELETE CASCADE removes the child that the batch had just written. The
// sequential path (and the origin) keep the child.
func TestAdvOrder_ParentRecreatedAfterChildTableFirst(t *testing.T) {
	rows := []batchRow{
		{c: 1, seq: 1, table: "app.kid", op: "D", pk: `{"id":1}`, row: `{"id":1,"pid":1,"val":"old","code":"k1"}`},
		{c: 1, seq: 2, table: "app.par", op: "D", pk: `{"id":1}`, row: `{"id":1,"code":"p1","name":"d"}`},
		{c: 2, seq: 1, table: "app.par", op: "I", pk: `{"id":1}`, row: `{"id":1,"code":"p1","name":"new"}`},
		{c: 2, seq: 2, table: "app.kid", op: "I", pk: `{"id":1}`, row: `{"id":1,"pid":1,"val":"new","code":"k1"}`},
	}
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupCascadePair(t, false, false)
			a := advApplier(t, pool, p.force)
			advMustApply(t, a, rows...)
			if got := advScalar(t, pool, `SELECT coalesce(string_agg(val, ','), '<none>') FROM app.kid`); got != "new" {
				t.Fatalf("kid rows after batch = %s, want the re-created child 'new' (path %s)", got, a.LastPath())
			}
			if got := advScalar(t, pool, `SELECT name FROM app.par WHERE id = 1`); got != "new" {
				t.Fatalf("par name = %s", got)
			}
		})
	}
}

// TestAdvOrder_MixedFastAndSequentialTables: the same shape when the parent
// table takes the sequential path while the child table stays on the fast path.
// Sequential tables are applied after all fast tables, so the sequential
// parent's replayed DELETE cascades away a fast child row that a LATER
// transaction of the same batch had written. A parent table goes sequential
// not only for a secondary unique constraint but whenever its staged rows have
// more than one key set (for example one row carries a nullable column and
// another omits it), which is common. Found by the model property test (seed 3).
func TestAdvOrder_MixedFastAndSequentialTables(t *testing.T) {
	t.Skip("QUESTION 1: mixed fast+sequential batches lose rows; fix changes which batches take the fast path, needs an advisor ruling")
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T) *pgxpool.Pool
		par   []batchRow
	}{
		{"parent has a secondary unique", func(t *testing.T) *pgxpool.Pool { return setupCascadePair(t, false, true) },
			[]batchRow{
				{c: 1, seq: 2, table: "app.par", op: "D", pk: `{"id":1}`, row: `{"id":1,"code":"p1","name":"d"}`},
				{c: 3, seq: 1, table: "app.par", op: "I", pk: `{"id":1}`, row: `{"id":1,"code":"p1","name":"new"}`},
			}},
		{"parent rows have two key sets", func(t *testing.T) *pgxpool.Pool { return setupCascadePair(t, false, false) },
			[]batchRow{
				{c: 1, seq: 2, table: "app.par", op: "D", pk: `{"id":1}`, row: `{"id":1,"code":"p1","name":"d"}`},
				{c: 3, seq: 1, table: "app.par", op: "I", pk: `{"id":1}`, row: `{"id":1,"code":"p1","name":"new"}`},
				{c: 3, seq: 2, table: "app.par", op: "I", pk: `{"id":2}`, row: `{"id":2}`},
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := tc.setup(t)
			a := newApplier(t, pool)
			rows := []batchRow{
				{c: 1, seq: 1, table: "app.kid", op: "D", pk: `{"id":1}`, row: `{"id":1,"pid":1,"val":"old","code":"k1"}`},
			}
			rows = append(rows, tc.par...)
			rows = append(rows, batchRow{c: 4, seq: 1, table: "app.kid", op: "I", pk: `{"id":1}`, row: `{"id":1,"pid":1,"val":"new","code":"k1"}`})
			advMustApply(t, a, rows...)
			if got := advScalar(t, pool, `SELECT coalesce(string_agg(val, ','), '<none>') FROM app.kid`); got != "new" {
				t.Fatalf("kid rows = %s, want new (path %s)", got, a.LastPath())
			}
		})
	}
}
