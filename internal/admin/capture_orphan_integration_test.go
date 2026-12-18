//go:build integration

package admin_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/capture"
)

func captureOrphanExec(t *testing.T, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func captureOrphanTriggerCount(t *testing.T, pool *pgxpool.Pool, schema, table string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `
		SELECT count(*)
		  FROM pg_trigger t
		  JOIN pg_class c ON c.oid = t.tgrelid
		  JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE n.nspname = $1 AND c.relname = $2 AND NOT t.tgisinternal
		   AND (t.tgname = 'hs_no_truncate' OR t.tgname LIKE 'hs_cap_%'
		        OR t.tgname IN ('hs_touch', 'hs_lww_nodelete'))`, schema, table).Scan(&n); err != nil {
		t.Fatalf("count capture triggers: %v", err)
	}
	return n
}

func captureOrphanFunctionCount(t *testing.T, pool *pgxpool.Pool, names ...string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM pg_proc WHERE proname = ANY($1)`, names).Scan(&n); err != nil {
		t.Fatalf("count generated functions: %v", err)
	}
	return n
}

func captureOrphanFunctionNames(schema, name string) []string {
	tb := capture.Table{Schema: schema, Name: name}
	return []string{
		capture.FunctionName(tb, "ins"),
		capture.FunctionName(tb, "upd"),
		capture.FunctionName(tb, "del"),
	}
}

func TestPGCaptureInstaller_RemoveOrphanedCapture(t *testing.T) {
	cases := []struct {
		name           string
		schema         string
		table          string
		mode           string
		wantCaptureTrg int
	}{
		{name: "row public", schema: "public", table: "orphan_row", mode: "row", wantCaptureTrg: 2},
		{name: "statement public", schema: "public", table: "orphan_stmt", mode: "statement", wantCaptureTrg: 4},
		{name: "row quoted name", schema: "select", table: "Mixed Case", mode: "row", wantCaptureTrg: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool := migratedPool(t)
			ctx := context.Background()
			captureOrphanExec(t, pool, `CREATE SCHEMA IF NOT EXISTS "select"`)
			tableIdent := `"` + strings.ReplaceAll(tc.schema, `"`, `""`) + `"."` +
				strings.ReplaceAll(tc.table, `"`, `""`) + `"`
			captureOrphanExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('trading')`)
			captureOrphanExec(t, pool, `CREATE TABLE `+tableIdent+` (id int PRIMARY KEY, name text)`)
			captureOrphanExec(t, pool,
				`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
				 VALUES ($1, 'trading', $2, ARRAY['id'])`, tc.schema+"."+tc.table, tc.mode)

			inst := admin.NewCaptureInstaller(pool)
			if err := inst.Install(ctx, tc.schema+"."+tc.table); err != nil {
				t.Fatalf("Install: %v", err)
			}
			funcNames := captureOrphanFunctionNames(tc.schema, tc.table)
			if tc.mode == "statement" {
				if n := captureOrphanFunctionCount(t, pool, funcNames...); n != 3 {
					t.Fatalf("generated functions before orphan removal = %d, want 3", n)
				}
			}

			// Removing the table from hs_table (as admin apply does when it is
			// removed from sync.yaml) leaves capture triggers and functions behind.
			captureOrphanExec(t, pool, `DELETE FROM hs_table WHERE table_name = $1`, tc.schema+"."+tc.table)
			if n := captureOrphanTriggerCount(t, pool, tc.schema, tc.table); n != tc.wantCaptureTrg {
				t.Fatalf("orphan capture triggers after hs_table delete = %d, want %d", n, tc.wantCaptureTrg)
			}
			drifts, err := inst.Verify(ctx)
			if err != nil {
				t.Fatalf("Verify orphan: %v", err)
			}
			orphanNames := map[string]bool{}
			for _, d := range drifts {
				if d.Table == tc.schema+"."+tc.table && d.Kind == "orphan_trigger" {
					orphanNames[d.Detail] = true
				}
			}
			if len(orphanNames) != tc.wantCaptureTrg {
				t.Errorf("Verify orphan drifts = %+v, want %d orphan_trigger entries on %s.%s",
					drifts, tc.wantCaptureTrg, tc.schema, tc.table)
			}

			if err := inst.Remove(ctx, tc.schema+"."+tc.table); err != nil {
				t.Fatalf("Remove unregistered table: %v", err)
			}
			if n := captureOrphanTriggerCount(t, pool, tc.schema, tc.table); n != 0 {
				t.Errorf("triggers after orphan Remove = %d, want 0", n)
			}
			if n := captureOrphanFunctionCount(t, pool, funcNames...); n != 0 {
				t.Errorf("generated functions after orphan Remove = %d, want 0", n)
			}
			drifts, err = inst.Verify(ctx)
			if err != nil {
				t.Fatalf("Verify after orphan Remove: %v", err)
			}
			if len(drifts) != 0 {
				t.Errorf("Verify after orphan Remove = %+v, want clean", drifts)
			}
			// The second remove sees an existing table with nothing installed
			// and succeeds as a no-op.
			if err := inst.Remove(ctx, tc.schema+"."+tc.table); err != nil {
				t.Errorf("second orphan Remove: %v", err)
			}
		})
	}
}

func TestPGCaptureInstaller_RemoveOrphanedLWWTouchTriggers(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	captureOrphanExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('shared')`)
	captureOrphanExec(t, pool, `CREATE TABLE public.orphan_lww (
		id int PRIMARY KEY, name text NOT NULL,
		updated_at timestamptz NOT NULL, updated_by text NOT NULL, deleted_at timestamptz)`)
	captureOrphanExec(t, pool,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		 VALUES ('public.orphan_lww', 'shared', 'row', ARRAY['id'])`)
	captureOrphanExec(t, pool,
		`INSERT INTO hs_route (table_name, from_group, to_group, lww)
		 VALUES ('public.orphan_lww', 'store', 'hub', true)`)

	inst := admin.NewCaptureInstaller(pool)
	if err := inst.Install(ctx, "public.orphan_lww"); err != nil {
		t.Fatalf("Install: %v", err)
	}
	captureOrphanExec(t, pool, `DELETE FROM hs_route WHERE table_name = 'public.orphan_lww'`)
	captureOrphanExec(t, pool, `DELETE FROM hs_table WHERE table_name = 'public.orphan_lww'`)

	var touch int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM pg_trigger t
		  JOIN pg_class c ON c.oid = t.tgrelid
		  JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE n.nspname = 'public' AND c.relname = 'orphan_lww' AND NOT t.tgisinternal
		   AND t.tgname IN ('hs_touch', 'hs_lww_nodelete')`).Scan(&touch); err != nil {
		t.Fatalf("count touch triggers: %v", err)
	}
	if touch != 2 {
		t.Fatalf("orphan touch triggers before Remove = %d, want 2", touch)
	}

	if err := inst.Remove(ctx, "public.orphan_lww"); err != nil {
		t.Fatalf("Remove orphan LWW table: %v", err)
	}
	if n := captureOrphanTriggerCount(t, pool, "public", "orphan_lww"); n != 0 {
		t.Errorf("triggers after orphan LWW Remove = %d, want 0", n)
	}
	drifts, err := inst.Verify(ctx)
	if err != nil {
		t.Fatalf("Verify after orphan LWW Remove: %v", err)
	}
	if len(drifts) != 0 {
		t.Errorf("Verify after orphan LWW Remove = %+v, want clean", drifts)
	}
}
