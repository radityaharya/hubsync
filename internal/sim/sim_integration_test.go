//go:build integration

package sim

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/testutil"
)

func simTestDSN(t *testing.T) string {
	t.Helper()
	// NewDB creates a throwaway database on the shared server (HS_PG_DSN when
	// set, otherwise one testcontainers Postgres). Its DSN identifies the server
	// on which RunDB creates and drops its own hub and spoke databases.
	pool := testutil.NewDB(t)
	return testutil.DSN(t, pool)
}

func TestSimDB_Seeds1To5Green(t *testing.T) {
	dsn := simTestDSN(t)
	for seed := Seed(1); seed <= 5; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			res := RunDB(ctx, DBConfig{
				Seed:        seed,
				Spokes:      3,
				WorkloadOps: 12,
				DSN:         dsn,
			})
			if res.Err != nil {
				t.Fatalf("RunDB seed %d: %v", seed, res.Err)
			}
			if len(res.Violations) != 0 {
				t.Fatalf("RunDB seed %d violations: %v", seed, res.Violations)
			}
			if res.Seed != seed {
				t.Fatalf("result seed = %d, want %d", res.Seed, seed)
			}
		})
	}
}

func findInvariant(t *testing.T, name string) Invariant {
	t.Helper()
	for _, inv := range Invariants() {
		if inv.Name() == name {
			return inv
		}
	}
	t.Fatalf("unknown invariant %s", name)
	return nil
}

// execNoCapture runs sql with hubsync.applying = on so direct mutations do not
// create outbox rows through the installed capture triggers.
func execNoCapture(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin no-capture tx: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("set applying on: %v", err)
	}
	if _, err := tx.Exec(ctx, sql, args...); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("exec no-capture %q: %v", sql, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit no-capture %q: %v", sql, err)
	}
}

func queryInt64(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", sql, err)
	}
	return n
}

func queryString(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) string {
	t.Helper()
	var s string
	if err := pool.QueryRow(context.Background(), sql, args...).Scan(&s); err != nil {
		t.Fatalf("query %q: %v", sql, err)
	}
	return s
}

func mustViolation(t *testing.T, inv Invariant, w *World, wantTable, wantKeyContains, wantReasonContains string) Violation {
	t.Helper()
	vs, err := inv.Check(context.Background(), w)
	if err != nil {
		t.Fatalf("%s: %v", inv.Name(), err)
	}
	for _, v := range vs {
		if v.Invariant != inv.Name() {
			t.Fatalf("%s returned violation with invariant %q", inv.Name(), v.Invariant)
		}
		if strings.Contains(v.Detail, "table="+wantTable) &&
			strings.Contains(v.Detail, wantKeyContains) &&
			(wantReasonContains == "" || strings.Contains(v.Detail, wantReasonContains)) {
			return v
		}
	}
	t.Fatalf("%s: no violation matching table=%s key~%s reason~%s; got %+v",
		inv.Name(), wantTable, wantKeyContains, wantReasonContains, vs)
	return Violation{}
}

func TestSimDB_InvariantDetectsDivergence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	dsn := simTestDSN(t)

	env, err := newDBEnv(DBConfig{Seed: 3, Spokes: 3, WorkloadOps: 12, DSN: dsn})
	if err != nil {
		t.Fatalf("newDBEnv: %v", err)
	}
	defer env.cleanup()
	if err := env.prepare(ctx); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if err := env.runWorkload(ctx); err != nil {
		t.Fatalf("runWorkload: %v", err)
	}
	if qv, err := env.quiesce(ctx, 60*time.Second); err != nil {
		t.Fatalf("quiesce: %v", err)
	} else if qv != nil {
		t.Fatalf("quiesce violation: %+v", *qv)
	}
	env.stopAgents()

	hubPool := env.world.Hub.Pool
	store0 := env.world.Spokes[0]
	store1 := env.world.Spokes[1]

	// I2: mutate a hub-owned row on a spoke; the violation must name key.
	productID := queryInt64(t, hubPool, `SELECT min(product_id) FROM public.product`)
	origName := queryString(t, hubPool, `SELECT name FROM public.product WHERE product_id = $1`, productID)
	origSKU := queryString(t, hubPool, `SELECT sku FROM public.product WHERE product_id = $1`, productID)
	execNoCapture(t, store0.Pool,
		`UPDATE public.product SET name = name || '-tampered' WHERE product_id = $1`, productID)
	v := mustViolation(t, findInvariant(t, "I2_hub_rows_on_spokes"), env.world,
		"public.product", fmt.Sprintf(`"product_id": %d`, productID), "differs on "+store0.ID)
	if strings.Contains(v.Detail, "tampered") {
		t.Errorf("I2 violation detail leaked row value: %s", v.Detail)
	}
	execNoCapture(t, store0.Pool, `UPDATE public.product SET name = $2 WHERE product_id = $1`, productID, origName)

	// I2: delete a hub-owned row on one spoke.
	execNoCapture(t, store1.Pool, `DELETE FROM public.product WHERE product_id = $1`, productID)
	mustViolation(t, findInvariant(t, "I2_hub_rows_on_spokes"), env.world,
		"public.product", fmt.Sprintf(`"product_id": %d`, productID), "missing on "+store1.ID)
	execNoCapture(t, store1.Pool, `INSERT INTO public.product (product_id, sku, name) VALUES ($1, $2, $3)`,
		productID, origSKU, origName)

	// I1: delete a spoke-owned row on the hub; the spoke still has it.
	var owner *Node
	var siteID string
	var saleID int64
	for _, spoke := range env.world.Spokes {
		err := spoke.Pool.QueryRow(ctx,
			`SELECT site_id, sale_id FROM public.sale ORDER BY site_id, sale_id LIMIT 1`).Scan(&siteID, &saleID)
		if err == nil {
			owner = spoke
			break
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("find sale on %s: %v", spoke.ID, err)
		}
	}
	if owner == nil {
		t.Fatal("workload produced no sale row")
	}
	execNoCapture(t, hubPool, `DELETE FROM public.sale WHERE site_id = $1 AND sale_id = $2`, siteID, saleID)
	mustViolation(t, findInvariant(t, "I1_spoke_rows_on_hub"), env.world,
		"public.sale", `"sale_id": `+fmt.Sprintf("%d", saleID), "missing on hub")

	// I3: an LWW/shared table must be identical on all nodes.
	for _, node := range append([]*Node{env.world.Hub}, env.world.Spokes...) {
		execNoCapture(t, node.Pool, `CREATE TABLE public.shared_item (id int PRIMARY KEY, note text NOT NULL)`)
	}
	execNoCapture(t, hubPool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.shared_item', 'catalog', 'row', ARRAY['id'])`)
	execNoCapture(t, hubPool, `INSERT INTO hs_route (table_name, from_group, to_group, lww)
		VALUES ('public.shared_item', 'hub', 'store', true)`)
	execNoCapture(t, hubPool, `INSERT INTO public.shared_item (id, note) VALUES (7, 'secret-note')`)
	v = mustViolation(t, findInvariant(t, "I3_shared_tables_identical"), env.world,
		"public.shared_item", `"id": 7`, "")
	if strings.Contains(v.Detail, "secret-note") {
		t.Errorf("I3 violation detail leaked row value: %s", v.Detail)
	}

	// I5: a batch left in failed/ready/sent is stuck.
	const batchID = "11111111-1111-1111-1111-111111111111"
	execNoCapture(t, store0.Pool, `INSERT INTO hs_batch
		(batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts)
		VALUES ($1, 'hub', 'trading', 0, 1, 1, 1, 'failed', 1)`, batchID)
	mustViolation(t, findInvariant(t, "I5_no_stuck_batch"), env.world,
		"hs_batch", batchID, "status=failed")

	// I7: an old partition holding an unacked transaction is not droppable.
	now := env.world.Clock.Now().UTC()
	droppableDay := now.AddDate(0, 0, -4)
	createOldPartition(t, hubPool, "hs_outbox", droppableDay)
	if vs, err := findInvariant(t, "I7_old_partitions_droppable").Check(ctx, env.world); err != nil {
		t.Fatalf("I7 droppable check: %v", err)
	} else if len(vs) != 0 {
		t.Fatalf("empty old partition reported as not droppable: %+v", vs)
	}
	badDay := now.AddDate(0, 0, -3)
	createOldPartition(t, hubPool, "hs_txn", badDay)
	execNoCapture(t, hubPool, `INSERT INTO public.hs_txn (day, channel, commit_no, row_count)
		VALUES ($1, 'catalog', 999999999, 1)`, badDay.Format("2006-01-02"))
	v = mustViolation(t, findInvariant(t, "I7_old_partitions_droppable"), env.world,
		"hs_txn", badDay.Format("20060102"), "")
	if strings.Contains(v.Detail, "999999999") {
		// Commit numbers are metadata, not row contents, but keep the detail
		// focused on the partition key.
		t.Logf("I7 detail includes commit number: %s", v.Detail)
	}

	// I4 and I6 remain M3 stubs even with real pools.
	for _, name := range []string{"I4_commit_order_whole_txn", "I6_conflict_log_explains_lww"} {
		inv := findInvariant(t, name)
		vs, err := inv.Check(ctx, env.world)
		if err != nil || len(vs) != 0 {
			t.Errorf("%s stub returned (%v, %v), want nil, nil", name, vs, err)
		}
	}
}

func createOldPartition(t *testing.T, pool *pgxpool.Pool, parent string, day time.Time) {
	t.Helper()
	d := day.UTC().Format("2006-01-02")
	name := parent + "_" + day.UTC().Format("20060102")
	next := day.UTC().AddDate(0, 0, 1).Format("2006-01-02")
	// Identifiers are constructed from a formatted date, never user input.
	ident := pgx.Identifier{"public", name}.Sanitize()
	parentIdent := pgx.Identifier{"public", parent}.Sanitize()
	sql := fmt.Sprintf("CREATE TABLE %s PARTITION OF %s FOR VALUES FROM ('%s') TO ('%s')",
		ident, parentIdent, d, next)
	execNoCapture(t, pool, sql)
}
