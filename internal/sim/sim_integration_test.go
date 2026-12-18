//go:build integration

package sim

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/apply"
	"hubsync/internal/load"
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
	t.Setenv("HS_SIM_STOCKTAKE_LINES", "2500")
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

	// I4 and I6 must be clean on the valid (restored) state.
	for _, name := range []string{"I4_commit_order_whole_txn", "I6_conflict_log_explains_lww"} {
		inv := findInvariant(t, name)
		vs, err := inv.Check(ctx, env.world)
		if err != nil || len(vs) != 0 {
			t.Errorf("%s returned (%v, %v), want nil, nil", name, vs, err)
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

type testAppliedEntry struct {
	receiver  nodeRef
	sender    nodeRef
	peer      string
	channel   string
	batchID   string
	fromNo    int64
	toNo      int64
	appliedAt time.Time
}

func findAppliedGroup(t *testing.T, ctx context.Context, w *World) []testAppliedEntry {
	t.Helper()
	nodes := worldNodes(w)
	byID := make(map[string]nodeRef, len(nodes))
	for _, n := range nodes {
		byID[n.ID] = n
	}
	groups := make(map[string][]testAppliedEntry)
	var keys []string
	for _, rec := range nodes {
		applied, err := loadAppliedBatches(ctx, rec.Pool)
		if err != nil {
			t.Fatalf("load applied batches on %s: %v", rec.ID, err)
		}
		for _, a := range applied {
			sender, ok := byID[a.peer]
			if !ok {
				continue
			}
			info, _, channel, err := loadSenderBatch(ctx, sender.Pool, a.batchID)
			if err != nil {
				t.Fatalf("load sender batch %s on %s: %v", a.batchID, sender.ID, err)
			}
			e := testAppliedEntry{
				receiver:  rec,
				sender:    sender,
				peer:      a.peer,
				channel:   channel,
				batchID:   a.batchID,
				fromNo:    info.fromNo,
				toNo:      info.toNo,
				appliedAt: a.appliedAt,
			}
			key := rec.ID + "|" + sender.ID + "|" + channel
			if _, ok := groups[key]; !ok {
				keys = append(keys, key)
			}
			groups[key] = append(groups[key], e)
		}
	}
	sort.Strings(keys)
	for _, key := range keys {
		entries := groups[key]
		sort.SliceStable(entries, func(i, j int) bool {
			if !entries[i].appliedAt.Equal(entries[j].appliedAt) {
				return entries[i].appliedAt.Before(entries[j].appliedAt)
			}
			return entries[i].fromNo < entries[j].fromNo
		})
		if len(entries) >= 2 {
			return entries
		}
	}
	t.Fatalf("no receiver/sender/channel group with at least two applied batches; groups=%d", len(groups))
	return nil
}

type testConflictRow struct {
	node     nodeRef
	id       int64
	table    string
	pk       string
	decision string
}

func findConflicts(t *testing.T, ctx context.Context, w *World, decision string) []testConflictRow {
	t.Helper()
	var out []testConflictRow
	for _, n := range worldNodes(w) {
		rows, err := n.Pool.Query(ctx,
			`SELECT id, table_name, pk::text, decision
			   FROM hs_conflict_log
			  WHERE ($1 = '' OR decision = $1)
			  ORDER BY id`, decision)
		if err != nil {
			t.Fatalf("query hs_conflict_log on %s: %v", n.ID, err)
		}
		for rows.Next() {
			var c testConflictRow
			c.node = n
			if err := rows.Scan(&c.id, &c.table, &c.pk, &c.decision); err != nil {
				rows.Close()
				t.Fatalf("scan hs_conflict_log on %s: %v", n.ID, err)
			}
			out = append(out, c)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			t.Fatalf("read hs_conflict_log on %s: %v", n.ID, err)
		}
		rows.Close()
	}
	return out
}

func hasI4Violation(t *testing.T, ctx context.Context, w *World, wantSubstrs ...string) bool {
	t.Helper()
	vs, err := findInvariant(t, "I4_commit_order_whole_txn").Check(ctx, w)
	if err != nil {
		t.Fatalf("I4 check: %v", err)
	}
	for _, v := range vs {
		ok := true
		for _, sub := range wantSubstrs {
			if !strings.Contains(v.Detail, sub) {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	t.Fatalf("I4: no violation matching %v; got %+v", wantSubstrs, vs)
	return false
}

func hasI6Violation(t *testing.T, ctx context.Context, w *World, wantSubstrs ...string) bool {
	t.Helper()
	vs, err := findInvariant(t, "I6_conflict_log_explains_lww").Check(ctx, w)
	if err != nil {
		t.Fatalf("I6 check: %v", err)
	}
	for _, v := range vs {
		ok := true
		for _, sub := range wantSubstrs {
			if !strings.Contains(v.Detail, sub) {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	t.Fatalf("I6: no violation matching %v; got %+v", wantSubstrs, vs)
	return false
}

func TestSimDB_MissedFaultReportedAndFailsPolicy(t *testing.T) {
	t.Setenv("HS_SIM_STOCKTAKE_LINES", "2500")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	dsn := simTestDSN(t)
	var out bytes.Buffer
	env, err := newDBEnv(DBConfig{
		Seed:          3,
		Spokes:        3,
		WorkloadOps:   12,
		DSN:           dsn,
		Out:           &out,
		MinFiredRatio: 0.75,
	})
	if err != nil {
		t.Fatalf("newDBEnv: %v", err)
	}
	// A fault armed against a path the agent never calls cannot fire when the
	// pull fallback is disabled: both records must be reported missed and the
	// 0/2 ratio must trip F0_fault_coverage.
	env.faultWait = 150 * time.Millisecond
	env.disableFaultFallback = true
	env.faultPlanOverride = []faultPlan{
		{AtOp: 2, Kind: faultDropResponse, Target: 0, Method: "POST", PathPrefix: "/v1/never"},
		{AtOp: 4, Kind: faultDuplicateRequest, Target: 1, Method: "POST", PathPrefix: "/v1/never"},
	}
	res := runDBEnv(ctx, env, Result{Seed: 3})
	if res.Err != nil {
		t.Fatalf("runDBEnv: %v", res.Err)
	}
	var f0 []Violation
	for _, v := range res.Violations {
		if v.Invariant == "F0_fault_coverage" {
			f0 = append(f0, v)
			continue
		}
		t.Errorf("unexpected violation %s: %s", v.Invariant, v.Detail)
	}
	if len(f0) != 1 {
		t.Fatalf("F0 violations = %+v, want 1 (all=%+v)", f0, res.Violations)
	}
	for _, want := range []string{"fired 0/2", "minimum 0.75", "missed kinds: [drop_response,duplicate_request]"} {
		if !strings.Contains(f0[0].Detail, want) {
			t.Errorf("F0 detail %q does not contain %q", f0[0].Detail, want)
		}
	}
	if res.FaultsFired != 0 || res.FaultsPlanned != 2 {
		t.Fatalf("faults fired/planned = %d/%d, want 0/2", res.FaultsFired, res.FaultsPlanned)
	}
	if got := strings.Join(res.FaultsMissed, ","); got != "drop_response,duplicate_request" {
		t.Fatalf("FaultsMissed = %v, want [drop_response duplicate_request]", res.FaultsMissed)
	}
	if len(res.Faults) != 2 {
		t.Fatalf("Faults = %+v, want 2 records", res.Faults)
	}
	for _, rec := range res.Faults {
		if rec.Fired {
			t.Errorf("fault %s at op %d reported fired, want missed", rec.Kind, rec.AtOp)
		}
		if !strings.Contains(rec.Detail, "no matching request within") {
			t.Errorf("fault %s detail %q missing no-match text", rec.Kind, rec.Detail)
		}
		if !strings.Contains(rec.Detail, "fallback disabled") {
			t.Errorf("fault %s detail %q missing fallback-disabled text", rec.Kind, rec.Detail)
		}
	}
	wantSummary := "seed=3 faults fired=0/2 missed=[drop_response,duplicate_request]"
	outStr := out.String()
	failIdx := strings.Index(outStr, "FAIL seed=3 invariant=F0_fault_coverage:")
	sumIdx := strings.Index(outStr, wantSummary)
	if failIdx < 0 || sumIdx < 0 {
		t.Fatalf("output %q missing F0 FAIL or summary %q", outStr, wantSummary)
	}
	if sumIdx < failIdx {
		t.Fatalf("summary line appeared before F0 FAIL line in %q", outStr)
	}
}

func TestSimDB_FaultsActuallyFire(t *testing.T) {
	t.Setenv("HS_SIM_STOCKTAKE_LINES", "1500")
	dsn := simTestDSN(t)
	kinds := []faultKind{
		faultDropResponse, faultDuplicateRequest, faultCutResponse,
		faultKillRestart, faultPartition, faultRestartHub,
		faultHoldTx, faultAbortAfterCapture,
	}
	fired := make(map[faultKind]int)
	planned := make(map[faultKind]int)
	for seed := Seed(1); seed <= 3; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
			defer cancel()
			var out bytes.Buffer
			res := RunDB(ctx, DBConfig{
				Seed:        seed,
				Spokes:      3,
				WorkloadOps: 60,
				DSN:         dsn,
				Out:         &out,
			})
			if res.Err != nil {
				t.Fatalf("RunDB seed %d: %v\n%s", seed, res.Err, out.String())
			}
			if len(res.Violations) != 0 {
				t.Fatalf("RunDB seed %d violations: %+v\n%s", seed, res.Violations, out.String())
			}
			if res.FaultsPlanned != len(res.Faults) {
				t.Fatalf("FaultsPlanned = %d, records = %d", res.FaultsPlanned, len(res.Faults))
			}
			for _, rec := range res.Faults {
				planned[rec.Kind]++
				if rec.Fired {
					fired[rec.Kind]++
				} else {
					t.Logf("seed=%d missed %s at op %d target %d: %s", seed, rec.Kind, rec.AtOp, rec.Target, rec.Detail)
				}
			}
			t.Logf("%s", strings.TrimSpace(out.String()))
		})
	}
	var table strings.Builder
	table.WriteString("\nfault kind              fired/planned\n")
	for _, k := range kinds {
		fmt.Fprintf(&table, "%-23s %d/%d\n", k, fired[k], planned[k])
	}
	t.Log(table.String())
	for _, k := range kinds {
		if planned[k] == 0 {
			t.Errorf("fault kind %s was never planned across 3 seeds", k)
		}
		if fired[k] == 0 {
			t.Errorf("fault kind %s never fired across 3 seeds (%d planned)", k, planned[k])
		}
	}
}

// buildDeleteRowByPKSQL builds the direct delete used by the I6 negative
// test. PK columns decode through apply.PKColExpr so a jsonb primary key
// holding the JSON null literal matches its row.
func buildDeleteRowByPKSQL(table string, pkCols []string) (string, error) {
	from, err := tableFromClause(table)
	if err != nil {
		return "", err
	}
	tableIdent := strings.TrimSuffix(from, " AS t")
	if tableIdent == from {
		return "", fmt.Errorf("unexpected table clause %q", from)
	}
	left := make([]string, len(pkCols))
	right := make([]string, len(pkCols))
	for i, col := range pkCols {
		q := pgx.Identifier{col}.Sanitize()
		left[i] = "t." + q
		right[i] = apply.PKColExpr("r", col, "$1::jsonb")
	}
	return fmt.Sprintf(
		"DELETE FROM %s AS t WHERE (%s) = (SELECT %s FROM jsonb_populate_record(NULL::%s, $1::jsonb) AS r)",
		tableIdent, strings.Join(left, ", "), strings.Join(right, ", "), tableIdent), nil
}

// buildInsertRestoredRowSQL builds the direct insert used by the I6 negative
// test to restore a deleted row: PK columns decode with apply.PKColExpr (the
// JSON null literal) and other columns keep apply's fidelity expression over
// an explicit writable column list.
func buildInsertRestoredRowSQL(ctx context.Context, pool *pgxpool.Pool, table string, pkCols []string) (string, error) {
	schema, name, err := load.SplitTableName(table)
	if err != nil {
		return "", fmt.Errorf("sim: %w", err)
	}
	tableIdent := pgx.Identifier{schema, name}.Sanitize()
	rows, err := pool.Query(ctx, `SELECT a.attname::text, a.attidentity = 'a'
		FROM pg_attribute a
		JOIN pg_class c ON c.oid = a.attrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 AND c.relname = $2
		  AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''
		ORDER BY a.attnum`, schema, name)
	if err != nil {
		return "", fmt.Errorf("read columns of %s: %w", table, err)
	}
	defer rows.Close()
	pkSet := make(map[string]bool, len(pkCols))
	for _, col := range pkCols {
		pkSet[col] = true
	}
	var quotedCols, selectExprs []string
	identityAlways := false
	for rows.Next() {
		var col string
		var colIdentityAlways bool
		if err := rows.Scan(&col, &colIdentityAlways); err != nil {
			return "", fmt.Errorf("scan column of %s: %w", table, err)
		}
		q := pgx.Identifier{col}.Sanitize()
		quotedCols = append(quotedCols, q)
		if pkSet[col] {
			selectExprs = append(selectExprs, apply.PKColExpr("r", col, "$1::jsonb"))
		} else {
			selectExprs = append(selectExprs, apply.FidelityColExpr("r", col, "$1::jsonb"))
		}
		if colIdentityAlways {
			identityAlways = true
		}
	}
	if err := rows.Err(); err != nil {
		return "", fmt.Errorf("read columns of %s: %w", table, err)
	}
	if len(quotedCols) == 0 {
		return "", fmt.Errorf("table %s has no writable columns", table)
	}
	override := ""
	if identityAlways {
		override = " OVERRIDING SYSTEM VALUE"
	}
	return fmt.Sprintf(
		"INSERT INTO %s (%s)%s SELECT %s FROM jsonb_populate_record(NULL::%s, $1::jsonb) AS r",
		tableIdent, strings.Join(quotedCols, ", "), override,
		strings.Join(selectExprs, ", "), tableIdent), nil
}

func TestSimDB_I4I6NegativeDetection(t *testing.T) {
	t.Setenv("HS_SIM_STOCKTAKE_LINES", "2500")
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

	// Baseline: both invariants must be clean before corruption.
	if vs, err := findInvariant(t, "I4_commit_order_whole_txn").Check(ctx, env.world); err != nil || len(vs) != 0 {
		t.Fatalf("I4 baseline = (%v, %v)", vs, err)
	}
	if vs, err := findInvariant(t, "I6_conflict_log_explains_lww").Check(ctx, env.world); err != nil || len(vs) != 0 {
		t.Fatalf("I6 baseline = (%v, %v)", vs, err)
	}

	group := findAppliedGroup(t, ctx, env.world)
	first, second := group[0], group[1]

	t.Run("I4 shuffle applied_at order", func(t *testing.T) {
		for _, e := range []testAppliedEntry{first, second} {
			if _, err := e.receiver.Pool.Exec(ctx,
				`UPDATE hs_applied_batch SET applied_at = $2 WHERE batch_id = $1::uuid`,
				e.batchID, e.appliedAt); err != nil {
				t.Fatalf("restore applied_at: %v", err)
			}
		}
		// Swap the two applied_at values so the later range sorts first.
		if _, err := first.receiver.Pool.Exec(ctx,
			`UPDATE hs_applied_batch SET applied_at = $2 WHERE batch_id = $1::uuid`,
			first.batchID, second.appliedAt); err != nil {
			t.Fatalf("shuffle first applied_at: %v", err)
		}
		if _, err := second.receiver.Pool.Exec(ctx,
			`UPDATE hs_applied_batch SET applied_at = $2 WHERE batch_id = $1::uuid`,
			second.batchID, first.appliedAt); err != nil {
			t.Fatalf("shuffle second applied_at: %v", err)
		}
		hasI4Violation(t, ctx, env.world,
			"node="+first.receiver.ID, "peer="+first.peer, "channel="+first.channel,
			"batch="+first.batchID, "prev_batch="+second.batchID)
		for _, e := range []testAppliedEntry{first, second} {
			if _, err := e.receiver.Pool.Exec(ctx,
				`UPDATE hs_applied_batch SET applied_at = $2 WHERE batch_id = $1::uuid`,
				e.batchID, e.appliedAt); err != nil {
				t.Fatalf("restore applied_at: %v", err)
			}
		}
		if vs, err := findInvariant(t, "I4_commit_order_whole_txn").Check(ctx, env.world); err != nil || len(vs) != 0 {
			t.Fatalf("I4 after restore = (%v, %v)", vs, err)
		}
	})

	t.Run("I4 missing applied batch", func(t *testing.T) {
		e := second
		if _, err := e.receiver.Pool.Exec(ctx,
			`DELETE FROM hs_applied_batch WHERE peer = $1 AND batch_id = $2::uuid`,
			e.peer, e.batchID); err != nil {
			t.Fatalf("delete applied batch: %v", err)
		}
		hasI4Violation(t, ctx, env.world,
			"node="+e.receiver.ID, "peer="+e.peer, "channel="+e.channel)
		if _, err := e.receiver.Pool.Exec(ctx,
			`INSERT INTO hs_applied_batch (peer, batch_id, applied_at) VALUES ($1, $2::uuid, $3)`,
			e.peer, e.batchID, e.appliedAt); err != nil {
			t.Fatalf("restore applied batch: %v", err)
		}
		if vs, err := findInvariant(t, "I4_commit_order_whole_txn").Check(ctx, env.world); err != nil || len(vs) != 0 {
			t.Fatalf("I4 after restore = (%v, %v)", vs, err)
		}
	})

	t.Run("I4 gap in ranges", func(t *testing.T) {
		gapFrom := first.toNo + 1
		newTo := second.toNo
		if gapFrom >= second.toNo {
			newTo = second.toNo + 1
		}
		if _, err := second.sender.Pool.Exec(ctx,
			`UPDATE hs_batch SET from_no = $2, to_no = $3 WHERE batch_id = $1::uuid`,
			second.batchID, gapFrom, newTo); err != nil {
			t.Fatalf("create gap: %v", err)
		}
		hasI4Violation(t, ctx, env.world,
			"node="+second.receiver.ID, "peer="+second.peer, "channel="+second.channel,
			"batch="+second.batchID)
		if _, err := second.sender.Pool.Exec(ctx,
			`UPDATE hs_batch SET from_no = $2, to_no = $3 WHERE batch_id = $1::uuid`,
			second.batchID, second.fromNo, second.toNo); err != nil {
			t.Fatalf("restore range: %v", err)
		}
		if vs, err := findInvariant(t, "I4_commit_order_whole_txn").Check(ctx, env.world); err != nil || len(vs) != 0 {
			t.Fatalf("I4 after restore = (%v, %v)", vs, err)
		}
	})

	conflicts := findConflicts(t, ctx, env.world, "")
	if len(conflicts) == 0 {
		t.Fatal("workload produced no hs_conflict_log rows")
	}
	winners := findConflicts(t, ctx, env.world, "incoming_won")
	if len(winners) == 0 {
		t.Fatalf("workload produced no incoming_won hs_conflict_log rows (all=%d)", len(conflicts))
	}

	t.Run("I6 flip logged decision", func(t *testing.T) {
		c := conflicts[0]
		flipped := "incoming_won"
		if c.decision == "incoming_won" {
			flipped = "local_won"
		}
		if _, err := c.node.Pool.Exec(ctx,
			`UPDATE hs_conflict_log SET decision = $2 WHERE id = $1`, c.id, flipped); err != nil {
			t.Fatalf("flip decision: %v", err)
		}
		hasI6Violation(t, ctx, env.world,
			"node="+c.node.ID, "table="+c.table, "key="+c.pk, "decision="+flipped)
		if _, err := c.node.Pool.Exec(ctx,
			`UPDATE hs_conflict_log SET decision = $2 WHERE id = $1`, c.id, c.decision); err != nil {
			t.Fatalf("restore decision: %v", err)
		}
		if vs, err := findInvariant(t, "I6_conflict_log_explains_lww").Check(ctx, env.world); err != nil || len(vs) != 0 {
			t.Fatalf("I6 after restore = (%v, %v)", vs, err)
		}
	})

	t.Run("I6 delete winner", func(t *testing.T) {
		c := winners[0]
		ctl, err := loadControl(ctx, env.world.Hub.Pool)
		if err != nil {
			t.Fatalf("load control: %v", err)
		}
		pkCols, err := ctl.pkFor(c.table)
		if err != nil {
			t.Fatalf("pk for %s: %v", c.table, err)
		}
		selSQL, err := buildRowByPKSQL(c.table, pkCols)
		if err != nil {
			t.Fatalf("build select: %v", err)
		}
		var rowJSON string
		if err := c.node.Pool.QueryRow(ctx, selSQL, c.pk).Scan(&rowJSON); err != nil {
			t.Fatalf("read winner row: %v", err)
		}
		delSQL, err := buildDeleteRowByPKSQL(c.table, pkCols)
		if err != nil {
			t.Fatalf("build delete: %v", err)
		}
		execNoCapture(t, c.node.Pool, delSQL, c.pk)
		hasI6Violation(t, ctx, env.world,
			"node="+c.node.ID, "table="+c.table, "key="+c.pk, "decision="+c.decision)
		insSQL, err := buildInsertRestoredRowSQL(ctx, c.node.Pool, c.table, pkCols)
		if err != nil {
			t.Fatalf("build insert: %v", err)
		}
		execNoCapture(t, c.node.Pool, insSQL, rowJSON)
		if vs, err := findInvariant(t, "I6_conflict_log_explains_lww").Check(ctx, env.world); err != nil || len(vs) != 0 {
			t.Fatalf("I6 after restore = (%v, %v)", vs, err)
		}
	})
}
