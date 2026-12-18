//go:build integration

package admin_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/testutil"
)

func adminTouchExec(t *testing.T, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func adminTouchTriggerCount(t *testing.T, pool *pgxpool.Pool, table string) int {
	t.Helper()
	var n int
	err := pool.QueryRow(context.Background(), `
		SELECT count(*)
		  FROM pg_trigger t
		  JOIN pg_class c ON c.oid = t.tgrelid
		  JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE n.nspname = 'public' AND c.relname = $1 AND NOT t.tgisinternal
		   AND t.tgname IN ('hs_touch', 'hs_lww_nodelete')`, table).Scan(&n)
	if err != nil {
		t.Fatalf("count touch triggers on %s: %v", table, err)
	}
	return n
}

func adminCaptureTriggerCount(t *testing.T, pool *pgxpool.Pool, table string) int {
	t.Helper()
	var n int
	err := pool.QueryRow(context.Background(), `
		SELECT count(*)
		  FROM pg_trigger t
		  JOIN pg_class c ON c.oid = t.tgrelid
		  JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE n.nspname = 'public' AND c.relname = $1 AND NOT t.tgisinternal
		   AND t.tgname LIKE 'hs_cap_%'`, table).Scan(&n)
	if err != nil {
		t.Fatalf("count capture triggers on %s: %v", table, err)
	}
	return n
}

func TestLWW_AdminCaptureInstallOnlyForLWWTables(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()

	adminTouchExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('shared')`)
	adminTouchExec(t, pool, `CREATE TABLE public.lww_items (
		id int PRIMARY KEY, name text NOT NULL,
		updated_at timestamptz NOT NULL, updated_by text NOT NULL, deleted_at timestamptz)`)
	adminTouchExec(t, pool, `CREATE TABLE public.disabled_lww_items (
		id int PRIMARY KEY, name text NOT NULL,
		updated_at timestamptz NOT NULL, updated_by text NOT NULL, deleted_at timestamptz)`)
	adminTouchExec(t, pool, `CREATE TABLE public.plain_items (id int PRIMARY KEY, name text NOT NULL)`)

	for _, table := range []string{"public.lww_items", "public.disabled_lww_items", "public.plain_items"} {
		adminTouchExec(t, pool,
			`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
			 VALUES ($1, 'shared', 'row', ARRAY['id'])`, table)
	}
	adminTouchExec(t, pool,
		`INSERT INTO hs_route (table_name, from_group, to_group, lww, enabled)
		 VALUES ('public.lww_items', 'store', 'hub', true, true),
		        ('public.disabled_lww_items', 'store', 'hub', true, false),
		        ('public.plain_items', 'store', 'hub', false, true)`)

	inst := admin.NewCaptureInstaller(pool)
	for _, table := range []string{"public.lww_items", "public.disabled_lww_items", "public.plain_items"} {
		if err := inst.Install(ctx, table); err != nil {
			t.Fatalf("Install(%s): %v", table, err)
		}
	}

	if n := adminTouchTriggerCount(t, pool, "lww_items"); n != 2 {
		t.Errorf("touch triggers on lww_items = %d, want 2", n)
	}
	for _, table := range []string{"disabled_lww_items", "plain_items"} {
		if n := adminTouchTriggerCount(t, pool, table); n != 0 {
			t.Errorf("touch triggers on %s = %d, want 0", table, n)
		}
	}

	drifts, err := inst.Verify(ctx)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if len(drifts) != 0 {
		t.Errorf("Verify after install = %+v, want no drift", drifts)
	}

	if err := inst.Remove(ctx, "public.lww_items"); err != nil {
		t.Fatalf("Remove(public.lww_items): %v", err)
	}
	if n := adminTouchTriggerCount(t, pool, "lww_items"); n != 0 {
		t.Errorf("touch triggers after Remove = %d, want 0", n)
	}
	if n := adminCaptureTriggerCount(t, pool, "lww_items"); n != 0 {
		t.Errorf("capture triggers after Remove = %d, want 0", n)
	}
}

func TestLWW_AdminCaptureVerifyReportsTouchDrift(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()

	adminTouchExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('shared')`)
	adminTouchExec(t, pool, `CREATE TABLE public.lww_items (
		id int PRIMARY KEY, name text NOT NULL,
		updated_at timestamptz NOT NULL, updated_by text NOT NULL, deleted_at timestamptz)`)
	adminTouchExec(t, pool,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		 VALUES ('public.lww_items', 'shared', 'row', ARRAY['id'])`)
	adminTouchExec(t, pool,
		`INSERT INTO hs_route (table_name, from_group, to_group, lww)
		 VALUES ('public.lww_items', 'store', 'hub', true)`)

	inst := admin.NewCaptureInstaller(pool)
	if err := inst.Install(ctx, "public.lww_items"); err != nil {
		t.Fatalf("Install: %v", err)
	}
	adminTouchExec(t, pool, `DROP TRIGGER hs_touch ON public.lww_items`)

	drifts, err := inst.Verify(ctx)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	var found bool
	for _, d := range drifts {
		if d.Table == "public.lww_items" && d.Kind == "missing_trigger" && strings.Contains(d.Detail, "hs_touch") {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("Verify drifts = %+v, want missing hs_touch drift on public.lww_items", drifts)
	}
}

// TestLWW_AdminCaptureReconcilesTouchTriggersWhenRouteChanges: disabling or
// clearing lww on a route must remove the hs_touch/hs_lww_nodelete triggers.
// Left behind, hs_lww_nodelete blocks every hard DELETE on what is now an
// ordinary table, and Verify never reports the stale triggers. Re-running
// capture install must also report them as drift until it removes them.
func TestLWW_AdminCaptureReconcilesTouchTriggersWhenRouteChanges(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()

	adminTouchExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('shared')`)
	adminTouchExec(t, pool, `CREATE TABLE public.lww_items (
		id int PRIMARY KEY, name text NOT NULL,
		updated_at timestamptz NOT NULL, updated_by text NOT NULL, deleted_at timestamptz)`)
	adminTouchExec(t, pool,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		 VALUES ('public.lww_items', 'shared', 'row', ARRAY['id'])`)
	adminTouchExec(t, pool,
		`INSERT INTO hs_route (table_name, from_group, to_group, lww)
		 VALUES ('public.lww_items', 'store', 'hub', true)`)

	inst := admin.NewCaptureInstaller(pool)
	if err := inst.Install(ctx, "public.lww_items"); err != nil {
		t.Fatalf("Install LWW: %v", err)
	}
	if n := adminTouchTriggerCount(t, pool, "lww_items"); n != 2 {
		t.Fatalf("touch triggers on lww_items = %d, want 2", n)
	}

	adminTouchExec(t, pool, `UPDATE hs_route SET enabled = false WHERE table_name = 'public.lww_items'`)
	drifts, err := inst.Verify(ctx)
	if err != nil {
		t.Fatalf("Verify with disabled LWW route: %v", err)
	}
	orphans := map[string]bool{}
	for _, d := range drifts {
		if d.Table == "public.lww_items" && d.Kind == "orphan_trigger" {
			orphans[d.Detail] = true
		}
	}
	for _, name := range []string{"hs_touch", "hs_lww_nodelete"} {
		if !orphans[name] {
			t.Errorf("Verify drifts = %+v, want orphan_trigger %s on public.lww_items", drifts, name)
		}
	}

	if err := inst.Install(ctx, "public.lww_items"); err != nil {
		t.Fatalf("Install after disabling LWW: %v", err)
	}
	if n := adminTouchTriggerCount(t, pool, "lww_items"); n != 0 {
		t.Errorf("touch triggers after non-LWW install = %d, want 0", n)
	}
	drifts, err = inst.Verify(ctx)
	if err != nil {
		t.Fatalf("Verify after non-LWW install: %v", err)
	}
	if len(drifts) != 0 {
		t.Errorf("Verify after non-LWW install = %+v, want no drift", drifts)
	}

	// Hard DELETE is allowed again now that the table is not LWW.
	adminTouchExec(t, pool, `INSERT INTO public.lww_items (id, name, updated_at, updated_by)
		VALUES (1, 'x', now(), 'store-017')`)
	adminTouchExec(t, pool, `DELETE FROM public.lww_items WHERE id = 1`)
}
