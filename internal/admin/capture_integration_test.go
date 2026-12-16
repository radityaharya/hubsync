//go:build integration

package admin_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
)

func captureExec(t *testing.T, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func captureTriggerCount(t *testing.T, pool *pgxpool.Pool, schema, table string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `
		SELECT count(*)
		  FROM pg_trigger t
		  JOIN pg_class c ON c.oid = t.tgrelid
		  JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE n.nspname = $1 AND c.relname = $2 AND NOT t.tgisinternal
		   AND (t.tgname = 'hs_no_truncate' OR t.tgname LIKE 'hs_cap_%')`, schema, table).Scan(&n); err != nil {
		t.Fatalf("count capture triggers: %v", err)
	}
	return n
}

func TestPGCaptureInstaller_InstallUnregisteredTable(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	captureExec(t, pool, `CREATE TABLE public.unregistered (id int PRIMARY KEY, name text)`)

	err := admin.NewCaptureInstaller(pool).Install(ctx, "public.unregistered")
	if err == nil {
		t.Fatal("Install on unregistered table succeeded, want error")
	}
	if !strings.Contains(err.Error(), "hs_table") || !strings.Contains(err.Error(), "admin apply") {
		t.Errorf("Install error = %q, want it to mention hs_table and admin apply", err.Error())
	}
	if n := captureTriggerCount(t, pool, "public", "unregistered"); n != 0 {
		t.Errorf("capture triggers on rejected table = %d, want 0", n)
	}
}

func TestPGCaptureInstaller_RemoveUnregisteredTable(t *testing.T) {
	pool := migratedPool(t)
	err := admin.NewCaptureInstaller(pool).Remove(context.Background(), "public.missing")
	if err == nil {
		t.Fatal("Remove on unregistered table succeeded, want error")
	}
	if !strings.Contains(err.Error(), "hs_table") {
		t.Errorf("Remove error = %q, want it to mention hs_table", err.Error())
	}
}

func TestPGCaptureInstaller_UnqualifiedTableName(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	captureExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('trading')`)
	captureExec(t, pool, `CREATE TABLE public.items (id int PRIMARY KEY, name text)`)
	captureExec(t, pool,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES ('public.items', 'trading', 'row', ARRAY['id'])`)

	inst := admin.NewCaptureInstaller(pool)
	if err := inst.Install(ctx, "items"); err != nil {
		t.Fatalf("Install with unqualified name: %v", err)
	}
	drifts, err := inst.Verify(ctx)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if len(drifts) != 0 {
		t.Errorf("Verify after install = %+v, want no drift", drifts)
	}
	if err := inst.Remove(ctx, "items"); err != nil {
		t.Fatalf("Remove with unqualified name: %v", err)
	}
	if n := captureTriggerCount(t, pool, "public", "items"); n != 0 {
		t.Errorf("capture triggers after Remove = %d, want 0", n)
	}
}
