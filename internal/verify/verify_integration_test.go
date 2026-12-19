//go:build integration

package verify_test

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/testutil"
	"hubsync/internal/verify"
)

func newPair(t *testing.T) (hub, node *pgxpool.Pool) {
	t.Helper()
	hub = testutil.NewMigratedDB(t, "hub")
	node = testutil.NewMigratedDB(t, "store-017")
	return hub, node
}

func execBoth(t *testing.T, hub, node *pgxpool.Pool, stmt string) {
	t.Helper()
	ctx := context.Background()
	for i, p := range []*pgxpool.Pool{hub, node} {
		if _, err := p.Exec(ctx, stmt); err != nil {
			t.Fatalf("exec on side %d: %v\n%s", i, err, stmt)
		}
	}
}

func TestM4Verify_EqualLargeTablesAndDefaultRegistry(t *testing.T) {
	hub, node := newPair(t)
	ctx := context.Background()
	execBoth(t, hub, node, `CREATE TABLE public.single_pk (id int PRIMARY KEY, v text NOT NULL)`)
	execBoth(t, hub, node, `CREATE TABLE public.comp_pk (
		store_id int NOT NULL,
		line_no int NOT NULL,
		v text NOT NULL,
		PRIMARY KEY (store_id, line_no)
	)`)
	execBoth(t, hub, node, `INSERT INTO public.single_pk (id, v)
		SELECT g, 'v-' || g FROM generate_series(1, 20000) g`)
	execBoth(t, hub, node, `INSERT INTO public.comp_pk (store_id, line_no, v)
		SELECT g % 10, g, 'line-' || g FROM generate_series(1, 20000) g`)

	// Register tables on the hub; the node relies on the pg_index fallback.
	if _, err := hub.Exec(ctx, `INSERT INTO hs_channel (channel) VALUES ('catalog')`); err != nil {
		t.Fatalf("insert hs_channel: %v", err)
	}
	if _, err := hub.Exec(ctx, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES
		('public.comp_pk', 'catalog', 'row', ARRAY['store_id', 'line_no']),
		('public.single_pk', 'catalog', 'row', ARRAY['id'])`); err != nil {
		t.Fatalf("insert hs_table: %v", err)
	}

	rep, err := verify.Compare(ctx, hub, node, verify.Options{
		Tables: []string{"public.single_pk", "public.comp_pk"},
		Ranges: 64,
	})
	if err != nil {
		t.Fatalf("Compare explicit tables: %v", err)
	}
	if !rep.Equal() {
		t.Errorf("Compare explicit tables = %+v, want equal", rep)
	}
	if len(rep.Tables) != 2 {
		t.Fatalf("len(Tables) = %d, want 2", len(rep.Tables))
	}
	for i, want := range []string{"public.single_pk", "public.comp_pk"} {
		tr := rep.Tables[i]
		if tr.Table != want {
			t.Errorf("Tables[%d].Table = %q, want %q", i, tr.Table, want)
		}
		if tr.RowsA != 20000 || tr.RowsB != 20000 {
			t.Errorf("%s rows = %d/%d, want 20000/20000", tr.Table, tr.RowsA, tr.RowsB)
		}
		if !tr.Equal || tr.Error != "" || len(tr.Ranges) != 0 || len(tr.Keys) != 0 {
			t.Errorf("%s = %+v, want equal with no details", tr.Table, tr)
		}
	}

	// Default table list comes from the hub's hs_table, ordered by name.
	def, err := verify.Compare(ctx, hub, node, verify.Options{Ranges: 64})
	if err != nil {
		t.Fatalf("Compare default tables: %v", err)
	}
	if !def.Equal() || len(def.Tables) != 2 {
		t.Fatalf("Compare default tables = %+v, want 2 equal tables", def)
	}
	if def.Tables[0].Table != "public.comp_pk" || def.Tables[1].Table != "public.single_pk" {
		t.Errorf("default table order = [%s %s], want [public.comp_pk public.single_pk]",
			def.Tables[0].Table, def.Tables[1].Table)
	}
}

func TestM4Verify_ModifiedRowOneBucketAndKey(t *testing.T) {
	hub, node := newPair(t)
	ctx := context.Background()
	execBoth(t, hub, node, `CREATE TABLE public.items (id int PRIMARY KEY, v text NOT NULL)`)
	execBoth(t, hub, node, `INSERT INTO public.items (id, v)
		SELECT g, 'v-' || g FROM generate_series(1, 20000) g`)
	if _, err := node.Exec(ctx, `UPDATE public.items SET v = 'changed' WHERE id = 12345`); err != nil {
		t.Fatalf("update node row: %v", err)
	}

	rep, err := verify.Compare(ctx, hub, node, verify.Options{
		Tables: []string{"public.items"},
		Ranges: 64,
	})
	if err != nil {
		t.Fatalf("Compare: %v", err)
	}
	if rep.Equal() {
		t.Fatalf("Compare = equal, want difference: %+v", rep)
	}
	tr := rep.Tables[0]
	if tr.RowsA != 20000 || tr.RowsB != 20000 {
		t.Errorf("rows = %d/%d, want 20000/20000", tr.RowsA, tr.RowsB)
	}
	if len(tr.Ranges) != 1 {
		t.Fatalf("len(Ranges) = %d, want exactly 1: %+v", len(tr.Ranges), tr.Ranges)
	}
	rm := tr.Ranges[0]
	if rm.CountA != rm.CountB || rm.MD5A == rm.MD5B {
		t.Errorf("range mismatch = %+v, want equal counts and differing md5", rm)
	}
	if len(rm.KeyLow) == 0 || len(rm.KeyHigh) == 0 {
		t.Errorf("range key bounds = %q..%q, want both set", rm.KeyLow, rm.KeyHigh)
	}
	if len(tr.Keys) != 1 {
		t.Fatalf("len(Keys) = %d, want 1: %+v", len(tr.Keys), tr.Keys)
	}
	k := tr.Keys[0]
	if k.Reason != verify.ReasonChanged {
		t.Errorf("key reason = %q, want %q", k.Reason, verify.ReasonChanged)
	}
	var pk map[string]json.RawMessage
	if err := json.Unmarshal(k.PK, &pk); err != nil {
		t.Fatalf("decode reported pk %s: %v", k.PK, err)
	}
	if string(pk["id"]) != "12345" {
		t.Errorf("reported pk id = %s, want 12345", pk["id"])
	}
}

func TestM4Verify_DeletedAndExtraRowsReported(t *testing.T) {
	hub, node := newPair(t)
	ctx := context.Background()
	execBoth(t, hub, node, `CREATE TABLE public.items (id int PRIMARY KEY, v text NOT NULL)`)
	execBoth(t, hub, node, `INSERT INTO public.items (id, v)
		SELECT g, 'v-' || g FROM generate_series(1, 100) g`)

	// Delete 50 on the node and add 101 on the node: same row count, two key diffs.
	if _, err := node.Exec(ctx, `DELETE FROM public.items WHERE id = 50`); err != nil {
		t.Fatalf("delete node row: %v", err)
	}
	if _, err := node.Exec(ctx, `INSERT INTO public.items (id, v) VALUES (101, 'extra')`); err != nil {
		t.Fatalf("insert extra node row: %v", err)
	}

	rep, err := verify.Compare(ctx, hub, node, verify.Options{
		Tables: []string{"public.items"},
		Ranges: 16,
	})
	if err != nil {
		t.Fatalf("Compare: %v", err)
	}
	tr := rep.Tables[0]
	if tr.RowsA != 100 || tr.RowsB != 100 {
		t.Errorf("rows = %d/%d, want 100/100", tr.RowsA, tr.RowsB)
	}
	if len(tr.Keys) != 2 {
		t.Fatalf("len(Keys) = %d, want 2: %+v", len(tr.Keys), tr.Keys)
	}
	reasons := map[string]string{}
	for _, k := range tr.Keys {
		reasons[k.Reason] = string(k.PK)
	}
	if !strings.Contains(reasons[verify.ReasonOnlyHub], "50") {
		t.Errorf("only_hub key = %q, want id 50", reasons[verify.ReasonOnlyHub])
	}
	if !strings.Contains(reasons[verify.ReasonOnlyNode], "101") {
		t.Errorf("only_node key = %q, want id 101", reasons[verify.ReasonOnlyNode])
	}

	// Restore equality, then delete only on the node: row counts differ.
	if _, err := node.Exec(ctx, `INSERT INTO public.items (id, v) VALUES (50, 'v-50')`); err != nil {
		t.Fatalf("restore node row 50: %v", err)
	}
	if _, err := node.Exec(ctx, `DELETE FROM public.items WHERE id = 101`); err != nil {
		t.Fatalf("delete node extra row: %v", err)
	}
	if _, err := node.Exec(ctx, `DELETE FROM public.items WHERE id = 77`); err != nil {
		t.Fatalf("delete node row 77: %v", err)
	}
	rep, err = verify.Compare(ctx, hub, node, verify.Options{
		Tables: []string{"public.items"},
		Ranges: 16,
	})
	if err != nil {
		t.Fatalf("Compare after delete: %v", err)
	}
	tr = rep.Tables[0]
	if tr.RowsA != 100 || tr.RowsB != 99 {
		t.Errorf("rows after delete = %d/%d, want 100/99", tr.RowsA, tr.RowsB)
	}
	if len(tr.Keys) != 1 || tr.Keys[0].Reason != verify.ReasonOnlyHub || !strings.Contains(string(tr.Keys[0].PK), "77") {
		t.Errorf("keys after delete = %+v, want only_hub id 77", tr.Keys)
	}
}

func TestM4Verify_ColumnTypesAndPhysicalOrder(t *testing.T) {
	hub, node := newPair(t)
	ctx := context.Background()
	create := `CREATE TABLE public.typed (
		id int PRIMARY KEY,
		amount numeric(20,6) NOT NULL,
		label text,
		note text,
		meta jsonb,
		at timestamptz NOT NULL
	)`
	execBoth(t, hub, node, create)
	insert := `INSERT INTO public.typed (id, amount, label, note, meta, at)
		SELECT id,
		       (12345678901234.123456 - id * 0.000001)::numeric(20,6),
		       CASE WHEN id % 7 = 0 THEN NULL ELSE 'café 漢字 😀 ' || id END,
		       CASE WHEN id % 5 = 0 THEN NULL ELSE repeat('x', id % 10) END,
		       CASE WHEN id % 3 = 0 THEN NULL
		            ELSE jsonb_build_object('a', id, 'b', 'x', 'arr', jsonb_build_array(true, null, 'ü'))
		       END,
		       '2026-12-16 00:00:00+00'::timestamptz + (id || ' seconds')::interval
		FROM generate_series(/*range*/) AS id`
	if _, err := hub.Exec(ctx, strings.ReplaceAll(insert, "/*range*/", "1, 200")); err != nil {
		t.Fatalf("insert hub typed rows: %v", err)
	}
	// Same rows inserted in reverse physical order on the node.
	if _, err := node.Exec(ctx, strings.ReplaceAll(insert, "/*range*/", "200, 1, -1")); err != nil {
		t.Fatalf("insert node typed rows: %v", err)
	}

	rep, err := verify.Compare(ctx, hub, node, verify.Options{
		Tables: []string{"public.typed"},
		Ranges: 16,
	})
	if err != nil {
		t.Fatalf("Compare typed: %v", err)
	}
	if !rep.Equal() {
		t.Fatalf("Compare typed = %+v, want equal", rep)
	}
	if rep.Tables[0].RowsA != 200 || rep.Tables[0].RowsB != 200 {
		t.Errorf("typed rows = %d/%d, want 200/200", rep.Tables[0].RowsA, rep.Tables[0].RowsB)
	}
}

func TestM4Verify_WhereRestrictsBothSides(t *testing.T) {
	hub, node := newPair(t)
	ctx := context.Background()
	execBoth(t, hub, node, `CREATE TABLE public.sales (
		store_id int NOT NULL,
		id int NOT NULL,
		v text NOT NULL,
		PRIMARY KEY (store_id, id)
	)`)
	execBoth(t, hub, node, `INSERT INTO public.sales (store_id, id, v)
		SELECT 1, g, 'same-' || g FROM generate_series(1, 50) g`)
	if _, err := hub.Exec(ctx, `INSERT INTO public.sales (store_id, id, v)
		SELECT 2, g, 'hub-' || g FROM generate_series(1, 10) g`); err != nil {
		t.Fatalf("insert hub store2 rows: %v", err)
	}
	if _, err := node.Exec(ctx, `INSERT INTO public.sales (store_id, id, v)
		SELECT 2, g, 'node-' || g FROM generate_series(1, 10) g`); err != nil {
		t.Fatalf("insert node store2 rows: %v", err)
	}

	all, err := verify.Compare(ctx, hub, node, verify.Options{
		Tables: []string{"public.sales"},
		Ranges: 16,
	})
	if err != nil {
		t.Fatalf("Compare without where: %v", err)
	}
	if all.Equal() {
		t.Fatalf("Compare without where = equal, want difference on store 2")
	}
	if all.Tables[0].RowsA != 60 || all.Tables[0].RowsB != 60 {
		t.Errorf("rows without where = %d/%d, want 60/60", all.Tables[0].RowsA, all.Tables[0].RowsB)
	}

	filtered, err := verify.Compare(ctx, hub, node, verify.Options{
		Tables: []string{"public.sales"},
		Ranges: 16,
		Where:  "t.store_id = 1",
	})
	if err != nil {
		t.Fatalf("Compare with where: %v", err)
	}
	if !filtered.Equal() {
		t.Fatalf("Compare with where = %+v, want equal", filtered)
	}
	if filtered.Tables[0].RowsA != 50 || filtered.Tables[0].RowsB != 50 {
		t.Errorf("rows with where = %d/%d, want 50/50", filtered.Tables[0].RowsA, filtered.Tables[0].RowsB)
	}
}

func TestM4Verify_MissingTableReported(t *testing.T) {
	hub, node := newPair(t)
	ctx := context.Background()
	if _, err := hub.Exec(ctx, `CREATE TABLE public.hub_only (id int PRIMARY KEY)`); err != nil {
		t.Fatalf("create hub_only: %v", err)
	}
	if _, err := node.Exec(ctx, `CREATE TABLE public.node_only (id int PRIMARY KEY)`); err != nil {
		t.Fatalf("create node_only: %v", err)
	}

	rep, err := verify.Compare(ctx, hub, node, verify.Options{
		Tables: []string{"public.hub_only", "public.node_only", "public.neither"},
		Ranges: 8,
	})
	if err != nil {
		t.Fatalf("Compare missing tables: %v", err)
	}
	if rep.Equal() {
		t.Fatalf("Compare missing tables = equal, want errors")
	}
	if len(rep.Tables) != 3 {
		t.Fatalf("len(Tables) = %d, want 3", len(rep.Tables))
	}
	wantErr := []string{"node", "hub", "both"}
	for i, want := range wantErr {
		tr := rep.Tables[i]
		if tr.Error == "" || tr.Equal {
			t.Errorf("%s = %+v, want Error and Equal false", tr.Table, tr)
			continue
		}
		if !strings.Contains(tr.Error, want) {
			t.Errorf("%s Error = %q, want substring %q", tr.Table, tr.Error, want)
		}
	}
}

func tableStats(t *testing.T, p *pgxpool.Pool, relname string) (stats [3]int64) {
	t.Helper()
	ctx := context.Background()
	// Flush stats when the server supports it so the before/after reads see
	// committed work promptly.
	var hasFlush bool
	if err := p.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_proc WHERE proname = 'pg_stat_force_next_flush')`).Scan(&hasFlush); err != nil {
		t.Fatalf("check pg_stat_force_next_flush: %v", err)
	}
	if hasFlush {
		if _, err := p.Exec(ctx, `SELECT pg_stat_force_next_flush()`); err != nil {
			t.Fatalf("force stats flush: %v", err)
		}
	}
	err := p.QueryRow(ctx,
		`SELECT coalesce(n_tup_ins, 0), coalesce(n_tup_upd, 0), coalesce(n_tup_del, 0)
		   FROM pg_stat_user_tables
		  WHERE schemaname = 'public' AND relname = $1`, relname).
		Scan(&stats[0], &stats[1], &stats[2])
	if errors.Is(err, pgx.ErrNoRows) {
		return [3]int64{}
	}
	if err != nil {
		t.Fatalf("read pg_stat_user_tables: %v", err)
	}
	return stats
}

func TestM4Verify_NeverModifiesData(t *testing.T) {
	hub, node := newPair(t)
	ctx := context.Background()
	execBoth(t, hub, node, `CREATE TABLE public.items (id int PRIMARY KEY, v text NOT NULL)`)
	execBoth(t, hub, node, `INSERT INTO public.items (id, v)
		SELECT g, 'v-' || g FROM generate_series(1, 100) g`)
	if _, err := node.Exec(ctx, `UPDATE public.items SET v = 'changed' WHERE id = 10`); err != nil {
		t.Fatalf("update node row: %v", err)
	}

	beforeHub := tableStats(t, hub, "items")
	beforeNode := tableStats(t, node, "items")

	rep, err := verify.Compare(ctx, hub, node, verify.Options{
		Tables: []string{"public.items"},
		Ranges: 8,
	})
	if err != nil {
		t.Fatalf("Compare: %v", err)
	}
	if rep.Equal() {
		t.Fatal("Compare = equal, want difference")
	}

	afterHub := tableStats(t, hub, "items")
	afterNode := tableStats(t, node, "items")
	if beforeHub != afterHub {
		t.Errorf("hub stats changed: %v -> %v", beforeHub, afterHub)
	}
	if beforeNode != afterNode {
		t.Errorf("node stats changed: %v -> %v", beforeNode, afterNode)
	}
}

func TestM4Verify_Performance200kMemoryBounded(t *testing.T) {
	hub, node := newPair(t)
	ctx := context.Background()
	execBoth(t, hub, node, `CREATE TABLE public.perf (id int PRIMARY KEY, v text NOT NULL)`)
	execBoth(t, hub, node, `INSERT INTO public.perf (id, v)
		SELECT g, 'value-' || g FROM generate_series(1, 200000) g`)

	runtime.GC()
	var m1 runtime.MemStats
	runtime.ReadMemStats(&m1)

	start := time.Now()
	rep, err := verify.Compare(ctx, hub, node, verify.Options{
		Tables: []string{"public.perf"},
		Ranges: 64,
	})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Compare 200k: %v", err)
	}
	if !rep.Equal() {
		t.Fatalf("Compare 200k = %+v, want equal", rep)
	}
	if rep.Tables[0].RowsA != 200000 || rep.Tables[0].RowsB != 200000 {
		t.Errorf("rows = %d/%d, want 200000/200000", rep.Tables[0].RowsA, rep.Tables[0].RowsB)
	}

	runtime.GC()
	var m2 runtime.MemStats
	runtime.ReadMemStats(&m2)
	heapGrowth := int64(m2.HeapAlloc) - int64(m1.HeapAlloc)
	totalAlloc := m2.TotalAlloc - m1.TotalAlloc
	t.Logf("200k compare elapsed=%s heapGrowth=%d totalAlloc=%d", elapsed, heapGrowth, totalAlloc)
	const limit = 64 << 20
	if heapGrowth >= limit {
		t.Errorf("heap growth = %d bytes, want < %d", heapGrowth, limit)
	}
	if totalAlloc >= limit {
		t.Errorf("total allocations = %d bytes, want < %d", totalAlloc, limit)
	}
}

func TestM4Verify_BucketKeyBoundsUseCCollation(t *testing.T) {
	hub, node := newPair(t)
	ctx := context.Background()
	execBoth(t, hub, node, `CREATE TABLE public.coll_pk (id text PRIMARY KEY, v text NOT NULL)`)
	execBoth(t, hub, node, `INSERT INTO public.coll_pk (id, v) VALUES ('a', 'v1'), ('B', 'v2')`)
	if _, err := node.Exec(ctx, `UPDATE public.coll_pk SET v = 'changed' WHERE id = 'a'`); err != nil {
		t.Fatalf("update node row: %v", err)
	}

	rep, err := verify.Compare(ctx, hub, node, verify.Options{
		Tables: []string{"public.coll_pk"},
		Ranges: 1,
	})
	if err != nil {
		t.Fatalf("Compare: %v", err)
	}
	tr := rep.Tables[0]
	if len(tr.Ranges) != 1 {
		t.Fatalf("len(Ranges) = %d, want 1: %+v", len(tr.Ranges), tr.Ranges)
	}
	var low, high struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(tr.Ranges[0].KeyLow, &low); err != nil {
		t.Fatalf("unmarshal KeyLow %q: %v", tr.Ranges[0].KeyLow, err)
	}
	if err := json.Unmarshal(tr.Ranges[0].KeyHigh, &high); err != nil {
		t.Fatalf("unmarshal KeyHigh %q: %v", tr.Ranges[0].KeyHigh, err)
	}
	if low.ID != "B" || high.ID != "a" {
		t.Fatalf("bucket bounds = %q..%q, want B..a (COLLATE \"C\")", low.ID, high.ID)
	}
}
