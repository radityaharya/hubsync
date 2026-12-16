//go:build integration

package db_test

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/db"
	"hubsync/internal/testutil"
)

func mustExec(t *testing.T, pool *pgxpool.Pool, sql string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

func assertCount(t *testing.T, pool *pgxpool.Pool, sql string, want int) {
	t.Helper()
	var got int
	if err := pool.QueryRow(context.Background(), sql).Scan(&got); err != nil {
		t.Fatalf("query %q: %v", sql, err)
	}
	if got != want {
		t.Fatalf("query %q: got %d, want %d", sql, got, want)
	}
}

func assertVersion(t *testing.T, pool *pgxpool.Pool, want int64) {
	t.Helper()
	got, err := db.MigrationVersion(context.Background(), pool)
	if err != nil {
		t.Fatalf("MigrationVersion: %v", err)
	}
	if got != want {
		t.Fatalf("MigrationVersion: got %d, want %d", got, want)
	}
}

// assertSchema asserts every table, sequence, function, index, trigger and
// partition from spec sections 3-5 exists after migrating up.
func assertSchema(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()

	tables := []string{
		"hs_meta", "hs_node", "hs_channel", "hs_table", "hs_route",
		"hs_txn", "hs_outbox", "hs_txn_default", "hs_outbox_default",
		"hs_cursor", "hs_batch", "hs_applied_batch", "hs_conflict_log",
		"hs_dead_letter",
	}
	for _, name := range tables {
		var ok bool
		if err := pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, "public."+name).Scan(&ok); err != nil {
			t.Fatalf("to_regclass(%s): %v", name, err)
		}
		if !ok {
			t.Errorf("relation %s missing", name)
		}
	}

	sequences := []string{"hs_outbox_seq", "hs_commit_seq"}
	for _, name := range sequences {
		var ok bool
		if err := pool.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			 WHERE n.nspname = 'public' AND c.relname = $1 AND c.relkind = 'S')`, name).Scan(&ok); err != nil {
			t.Fatalf("sequence %s: %v", name, err)
		}
		if !ok {
			t.Errorf("sequence %s missing", name)
		}
	}

	functions := []string{
		"hs_register(text,bigint)",
		"hs_capture_row()",
		"hs_block_truncate()",
		"hs_commit_ticket()",
		"hs_ensure_partitions(date,integer)",
		"hs_touch()",
		"hs_block_lww_delete()",
	}
	for _, sig := range functions {
		var ok bool
		if err := pool.QueryRow(ctx, `SELECT to_regprocedure($1) IS NOT NULL`, "public."+sig).Scan(&ok); err != nil {
			t.Fatalf("to_regprocedure(%s): %v", sig, err)
		}
		if !ok {
			t.Errorf("function %s missing", sig)
		}
	}

	indexes := []string{
		"hs_batch_one_open",
		"hs_txn_channel_commit_no_idx",
		"hs_outbox_txid_channel_seq_idx",
	}
	for _, name := range indexes {
		var ok bool
		if err := pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, "public."+name).Scan(&ok); err != nil {
			t.Fatalf("to_regclass(%s): %v", name, err)
		}
		if !ok {
			t.Errorf("index %s missing", name)
		}
	}

	var trig int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM pg_trigger
		WHERE tgrelid = 'public.hs_txn'::regclass
		  AND tgname = 'hs_commit_ticket'
		  AND tgconstraint <> 0
		  AND tgdeferrable AND tginitdeferred
		  AND NOT tgisinternal`).Scan(&trig); err != nil {
		t.Fatalf("trigger query: %v", err)
	}
	if trig != 1 {
		t.Errorf("hs_commit_ticket constraint trigger on hs_txn: got %d, want 1", trig)
	}

	// Today and 3 future daily partitions of hs_txn and hs_outbox, plus both DEFAULT partitions.
	var utcToday time.Time
	if err := pool.QueryRow(ctx, `SELECT (now() AT TIME ZONE 'UTC')::date`).Scan(&utcToday); err != nil {
		t.Fatalf("utc today: %v", err)
	}
	want := []string{"hs_outbox_default", "hs_txn_default"}
	for i := 0; i < 4; i++ {
		day := utcToday.AddDate(0, 0, i).Format("20060102")
		want = append(want, "hs_txn_"+day, "hs_outbox_"+day)
	}
	sort.Strings(want)

	rows, err := pool.Query(ctx, `
		SELECT c.relname
		FROM pg_inherits i
		JOIN pg_class c ON c.oid = i.inhrelid
		JOIN pg_class p ON p.oid = i.inhparent
		JOIN pg_namespace n ON n.oid = p.relnamespace
		WHERE n.nspname = 'public' AND p.relname IN ('hs_txn', 'hs_outbox')
		ORDER BY c.relname`)
	if err != nil {
		t.Fatalf("partition query: %v", err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan partition: %v", err)
		}
		got = append(got, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("partition rows: %v", err)
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("partitions:\ngot  %v\nwant %v", got, want)
	}
}

// TestMigrate_UpDownUp: migrate up, assert every section 3-5 object exists,
// reset down to 0, assert no hs_% relations or functions remain, then up again.
func TestMigrate_UpDownUp(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewDB(t)

	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up: %v", err)
	}
	assertVersion(t, pool, 4)
	assertSchema(t, pool)

	if err := db.Migrate(ctx, pool, "reset"); err != nil {
		t.Fatalf("migrate reset: %v", err)
	}
	assertVersion(t, pool, 0)
	assertCount(t, pool, `
		SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public' AND c.relname ~ '^hs_'`, 0)
	assertCount(t, pool, `
		SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
		WHERE n.nspname = 'public' AND p.proname ~ '^hs_'`, 0)

	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up again: %v", err)
	}
	assertVersion(t, pool, 4)
	assertSchema(t, pool)
}

// TestMigrate_UpTwiceNoop: running up twice applies nothing the second time.
func TestMigrate_UpTwiceNoop(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewDB(t)

	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up: %v", err)
	}
	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up (second): %v", err)
	}
	assertVersion(t, pool, 4)
	assertSchema(t, pool)
	assertCount(t, pool, `SELECT count(*) FROM goose_db_version WHERE version_id = 4`, 1)
}

// TestMigrate_DownOneStep: down rolls back one migration, up reapplies it.
func TestMigrate_DownOneStep(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewDB(t)

	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up: %v", err)
	}
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down: %v", err)
	}
	assertVersion(t, pool, 3)
	for _, sig := range []string{"public.hs_touch()", "public.hs_block_lww_delete()"} {
		var ok bool
		if err := pool.QueryRow(ctx, `SELECT to_regprocedure($1) IS NOT NULL`, sig).Scan(&ok); err != nil {
			t.Fatalf("to_regprocedure(%s): %v", sig, err)
		}
		if ok {
			t.Errorf("%s still exists after down", sig)
		}
	}
	var ok bool
	if err := pool.QueryRow(ctx, `SELECT to_regprocedure('public.hs_register(text,bigint)') IS NOT NULL`).Scan(&ok); err != nil {
		t.Fatalf("to_regprocedure: %v", err)
	}
	if !ok {
		t.Errorf("hs_register missing after rolling back 00004")
	}

	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up again: %v", err)
	}
	assertVersion(t, pool, 4)
	assertSchema(t, pool)
}

// TestMigrate_EnsurePartitionsIdempotent: hs_ensure_partitions does not error
// or recreate existing partitions, and reports the number it created.
func TestMigrate_EnsurePartitionsIdempotent(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewDB(t)
	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up: %v", err)
	}

	cases := []struct {
		name     string
		query    string
		want     int
		wantPart []string
	}{
		{
			name:  "today and next 3 already exist",
			query: `SELECT hs_ensure_partitions((now() AT TIME ZONE 'UTC')::date, 4)`,
			want:  0,
		},
		{
			name:  "today and next 3 again",
			query: `SELECT hs_ensure_partitions((now() AT TIME ZONE 'UTC')::date, 4)`,
			want:  0,
		},
		{
			name:     "two new days creates four partitions",
			query:    `SELECT hs_ensure_partitions((now() AT TIME ZONE 'UTC')::date + 4, 2)`,
			want:     4,
			wantPart: []string{"+4", "+5"},
		},
		{
			name:  "same two new days again",
			query: `SELECT hs_ensure_partitions((now() AT TIME ZONE 'UTC')::date + 4, 2)`,
			want:  0,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got int
			if err := pool.QueryRow(ctx, tc.query).Scan(&got); err != nil {
				t.Fatalf("%s: %v", tc.query, err)
			}
			if got != tc.want {
				t.Fatalf("hs_ensure_partitions: got %d, want %d", got, tc.want)
			}
		})
	}

	// Assert the partitions created for today+4 and today+5 exist under both tables.
	for _, offset := range []string{"+4", "+5"} {
		for _, parent := range []string{"hs_txn", "hs_outbox"} {
			query := fmt.Sprintf(`
				SELECT to_regclass(format('public.%%I', '%s_' || to_char((now() AT TIME ZONE 'UTC')::date + %s, 'YYYYMMDD'))) IS NOT NULL`,
				parent, offset)
			var ok bool
			if err := pool.QueryRow(ctx, query).Scan(&ok); err != nil {
				t.Fatalf("partition check %s %s: %v", parent, offset, err)
			}
			if !ok {
				t.Errorf("partition %s %s missing", parent, offset)
			}
		}
	}
}

func sqlLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// setupCaptureDB migrates a fresh database, sets the hubsync.* database
// settings, reconnects so new connections see them, and installs a row-mode
// capture trigger on public.items.
func setupCaptureDB(t *testing.T, nodeID string) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	base := testutil.NewDB(t)
	if err := db.Migrate(ctx, base, "up"); err != nil {
		t.Fatalf("migrate up: %v", err)
	}
	if _, err := base.Exec(ctx, fmt.Sprintf(`
DO $$
BEGIN
  EXECUTE format('ALTER DATABASE %%I SET hubsync.node_id = %%L', current_database(), %s);
  EXECUTE format('ALTER DATABASE %%I SET hubsync.max_txn_rows = %%L', current_database(), '500000');
  EXECUTE format('ALTER DATABASE %%I SET hubsync.cross_channel = %%L', current_database(), 'reject');
END $$;`, sqlLiteral(nodeID))); err != nil {
		t.Fatalf("alter database settings: %v", err)
	}

	pool, err := pgxpool.New(ctx, testutil.DSN(t, base))
	if err != nil {
		t.Fatalf("new pool: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}
	mustExec(t, pool, `
CREATE TABLE public.items (
  id   int PRIMARY KEY,
  name text NOT NULL
);
CREATE TRIGGER hs_cap_row AFTER INSERT OR UPDATE OR DELETE ON public.items
  FOR EACH ROW EXECUTE FUNCTION hs_capture_row('demo', 'id');`)
	return pool
}

// TestTCAP1_RowCaptureAfterMigrate: row-mode capture on a migrated database
// writes one hs_outbox row and one hs_txn row with a non-null commit_no,
// proving the commit ticket loads and fires.
func TestTCAP1_RowCaptureAfterMigrate(t *testing.T) {
	ctx := context.Background()
	pool := setupCaptureDB(t, "store1")

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO public.items (id, name) VALUES (1, 'alpha')`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	assertCount(t, pool, `
		SELECT count(*) FROM hs_outbox
		WHERE channel = 'demo' AND origin = 'store1' AND table_name = 'public.items' AND op = 'I'
		  AND pk = '{"id":1}'::jsonb AND row_data = '{"id":1,"name":"alpha"}'::jsonb`, 1)
	assertCount(t, pool, `SELECT count(*) FROM hs_outbox`, 1)
	assertCount(t, pool, `
		SELECT count(*) FROM hs_txn
		WHERE channel = 'demo' AND row_count = 1 AND commit_no IS NOT NULL AND commit_no > 0`, 1)
	assertCount(t, pool, `SELECT count(*) FROM hs_txn`, 1)
}

// TestTCAP2_RowCaptureRollback: a rolled-back application transaction leaves
// no hs_outbox or hs_txn row behind.
func TestTCAP2_RowCaptureRollback(t *testing.T) {
	ctx := context.Background()
	pool := setupCaptureDB(t, "store1")

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO public.items (id, name) VALUES (1, 'alpha')`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("rollback: %v", err)
	}

	assertCount(t, pool, `SELECT count(*) FROM hs_outbox`, 0)
	assertCount(t, pool, `SELECT count(*) FROM hs_txn`, 0)
}
