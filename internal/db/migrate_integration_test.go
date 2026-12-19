//go:build integration

package db_test

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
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
		"hs_register(text,bigint,bigint)",
		"hs_capture_row()",
		"hs_applying()",
		"hs_applying_refresh()",
		"hs_block_truncate()",
		"hs_commit_ticket()",
		"hs_ensure_partitions(date,integer)",
		"hs_touch()",
		"hs_block_lww_delete()",
		"hs_fx_key()",
		"hs_fx_col(anyelement,jsonb,text)",
		"hs_fx_has(regclass)",
		"hs_fx_sql(oid)",
		"hs_fx_marker(anyelement,jsonb)",
		"hs_fx_merge(anyelement,jsonb)",
		"hs_fx_text(anyelement)",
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

	var startedAtOK bool
	if err := pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM information_schema.columns
			WHERE table_schema = 'public' AND table_name = 'hs_txn'
			  AND column_name = 'started_at'
			  AND data_type = 'timestamp with time zone'
			  AND is_nullable = 'NO'
			  AND column_default = 'now()'
		)`).Scan(&startedAtOK); err != nil {
		t.Fatalf("hs_txn.started_at column query: %v", err)
	}
	if !startedAtOK {
		t.Errorf("hs_txn.started_at missing or not timestamptz NOT NULL DEFAULT now()")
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
	assertVersion(t, pool, 17)
	assertSchema(t, pool)
	var currentRole, applyingRole string
	if err := pool.QueryRow(ctx, `SELECT current_user`).Scan(&currentRole); err != nil {
		t.Fatalf("current_user: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT value FROM hs_meta WHERE key = 'applying_role'`).Scan(&applyingRole); err != nil {
		t.Fatalf("hs_meta applying_role: %v", err)
	}
	if applyingRole != currentRole {
		t.Errorf("fresh migration applying_role = %q, want %q", applyingRole, currentRole)
	}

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
	assertVersion(t, pool, 17)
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
	assertVersion(t, pool, 17)
	assertSchema(t, pool)
	assertCount(t, pool, `SELECT count(*) FROM goose_db_version WHERE version_id = 17`, 1)
}

// TestMigrate_DownOneStep: down rolls back one migration, up reapplies it.
// 00017 restores the pre-hardening capture and helper definitions; 00016
// restores the migration 00011 hs_applying_refresh definitions; 00015 is
// a no-op down (seeded watermarks are retained); 00014 restores the original
// hs_ensure_partitions table order; 00013 restores the pre-delete-fidelity
// hs_capture_row; 00012 drops hs_txn.byte_count and the byte-counting
// functions; 00011 restores the table-reading hs_applying; 00010 restores the
// non-monotonic hs_touch; 00009 restores ordinary trigger firing; 00008 drops
// owner_id/owner_key; 00007 restores the pre-fidelity hs_capture_row and
// replaces the hs_fx_* functions with no-op compatibility stubs; 00006
// restores the old hs_capture_row; 00005 drops hs_txn.started_at.
func TestMigrate_DownOneStep(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewDB(t)

	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up: %v", err)
	}
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down (00017): %v", err)
	}
	assertVersion(t, pool, 16)
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down (00016): %v", err)
	}
	assertVersion(t, pool, 15)
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down (00015): %v", err)
	}
	assertVersion(t, pool, 14)
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down (00014): %v", err)
	}
	assertVersion(t, pool, 13)
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down (00013): %v", err)
	}
	assertVersion(t, pool, 12)
	var mergeOldDelete bool
	if err := pool.QueryRow(ctx, `
		SELECT position('hs_fx_merge(OLD, jo)' in prosrc) > 0
		  FROM pg_proc
		 WHERE oid = 'public.hs_capture_row()'::regprocedure`).Scan(&mergeOldDelete); err != nil {
		t.Fatalf("read hs_capture_row after down 00013: %v", err)
	}
	if mergeOldDelete {
		t.Error("hs_capture_row still merges OLD after rolling back 00013")
	}
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down (00012): %v", err)
	}
	assertVersion(t, pool, 11)
	if columnExists(t, pool, "hs_txn", "byte_count") {
		t.Error("hs_txn.byte_count still exists after rolling back 00012")
	}
	var has3Arg bool
	if err := pool.QueryRow(ctx, `SELECT to_regprocedure('public.hs_register(text,bigint,bigint)') IS NOT NULL`).Scan(&has3Arg); err != nil {
		t.Fatalf("to_regprocedure 3-arg: %v", err)
	}
	if !has3Arg {
		t.Error("3-argument hs_register compatibility wrapper missing after rolling back 00012")
	}
	// Statement-mode functions generated by the newer binary still call the
	// 3-argument form; after rollback the wrapper ignores p_bytes and records
	// the row through the old 2-argument function.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin 3-arg compatibility check: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.max_txn_rows', '500000', true),
		set_config('hubsync.cross_channel', 'reject', true)`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("set capture settings: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT hs_register('migration_test', 1, 128)`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("3-argument hs_register after rollback 00012: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("rollback 3-arg compatibility check: %v", err)
	}
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down (00011): %v", err)
	}
	assertVersion(t, pool, 10)
	assertApplyingRoleChecked(t, pool)
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down (00010): %v", err)
	}
	assertVersion(t, pool, 9)
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down (00009): %v", err)
	}
	assertVersion(t, pool, 8)
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down (00008): %v", err)
	}
	assertVersion(t, pool, 7)
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down (00007): %v", err)
	}
	assertVersion(t, pool, 6)
	var hasFXText, hasFXKey, hasFXHas bool
	if err := pool.QueryRow(ctx, `
		SELECT to_regprocedure('public.hs_fx_text(anyelement)') IS NOT NULL,
		       to_regprocedure('public.hs_fx_key()') IS NOT NULL,
		       public.hs_fx_has('public.hs_txn'::regclass)`).
		Scan(&hasFXText, &hasFXKey, &hasFXHas); err != nil {
		t.Fatalf("hs_fx compatibility query after down: %v", err)
	}
	if hasFXText {
		t.Error("hs_fx_text still exists after rolling back 00007")
	}
	if !hasFXKey || hasFXHas {
		t.Errorf("hs_fx compatibility stubs after down: key=%v has=%v, want key=true has=false", hasFXKey, hasFXHas)
	}
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down (second): %v", err)
	}
	assertVersion(t, pool, 5)
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down (third): %v", err)
	}
	assertVersion(t, pool, 4)
	var hasStartedAt bool
	if err := pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM information_schema.columns
			WHERE table_schema = 'public' AND table_name = 'hs_txn' AND column_name = 'started_at'
		)`).Scan(&hasStartedAt); err != nil {
		t.Fatalf("started_at column query after down: %v", err)
	}
	if hasStartedAt {
		t.Errorf("hs_txn.started_at still exists after rolling back 00005")
	}
	for _, sig := range []string{"public.hs_touch()", "public.hs_block_lww_delete()"} {
		var ok bool
		if err := pool.QueryRow(ctx, `SELECT to_regprocedure($1) IS NOT NULL`, sig).Scan(&ok); err != nil {
			t.Fatalf("to_regprocedure(%s): %v", sig, err)
		}
		if !ok {
			t.Errorf("%s missing after rolling back 00005", sig)
		}
	}
	var ok bool
	if err := pool.QueryRow(ctx, `SELECT to_regprocedure('public.hs_register(text,bigint)') IS NOT NULL`).Scan(&ok); err != nil {
		t.Fatalf("to_regprocedure: %v", err)
	}
	if !ok {
		t.Errorf("hs_register missing after rolling back 00005")
	}

	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up again: %v", err)
	}
	assertVersion(t, pool, 17)
	assertSchema(t, pool)
	if err := pool.QueryRow(ctx, `
		SELECT position('hs_fx_merge(OLD, jo)' in prosrc) > 0
		  FROM pg_proc
		 WHERE oid = 'public.hs_capture_row()'::regprocedure`).Scan(&mergeOldDelete); err != nil {
		t.Fatalf("read hs_capture_row after re-up: %v", err)
	}
	if !mergeOldDelete {
		t.Error("hs_capture_row does not merge OLD after re-applying 00013")
	}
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

func columnExists(t *testing.T, pool *pgxpool.Pool, table, column string) bool {
	t.Helper()
	var ok bool
	if err := pool.QueryRow(context.Background(), `
		SELECT EXISTS (
			SELECT 1 FROM information_schema.columns
			WHERE table_schema = 'public' AND table_name = $1 AND column_name = $2
		)`, table, column).Scan(&ok); err != nil {
		t.Fatalf("column %s.%s query: %v", table, column, err)
	}
	return ok
}

// TestMigrate_F002_StartedAt: migration 00005 adds hs_txn.started_at on a
// database that already holds captured rows and partitions. Existing rows and
// outbox rows survive, existing rows get the migration time, partitions
// inherit the column, future partitions from hs_ensure_partitions have it,
// and new captured rows record the transaction start time (now()).
func TestMigrate_F002_StartedAt(t *testing.T) {
	ctx := context.Background()
	base := testutil.NewDB(t)
	if err := db.Migrate(ctx, base, "up"); err != nil {
		t.Fatalf("migrate up: %v", err)
	}
	for i := 0; i < 13; i++ { // 00017, 00016, 00015, 00014, 00013, 00012, 00011, 00010, 00009, 00008, 00007, 00006, then 00005
		if err := db.Migrate(ctx, base, "down"); err != nil {
			t.Fatalf("migrate down to 00004: %v", err)
		}
	}
	assertVersion(t, base, 4)

	if _, err := base.Exec(ctx, fmt.Sprintf(`
DO $$
BEGIN
  EXECUTE format('ALTER DATABASE %%I SET hubsync.node_id = %%L', current_database(), %s);
  EXECUTE format('ALTER DATABASE %%I SET hubsync.max_txn_rows = %%L', current_database(), '500000');
  EXECUTE format('ALTER DATABASE %%I SET hubsync.cross_channel = %%L', current_database(), 'reject');
END $$;`, sqlLiteral("store1"))); err != nil {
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

	mustExec(t, pool, `CREATE TABLE public.items (id int PRIMARY KEY, name text NOT NULL)`)
	mustExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('demo')`)
	mustExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.items', 'demo', 'row', ARRAY['id'])`)
	if err := admin.NewCaptureInstaller(pool).Install(ctx, "public.items"); err != nil {
		t.Fatalf("capture install: %v", err)
	}
	if columnExists(t, pool, "hs_txn", "started_at") {
		t.Fatal("hs_txn.started_at exists before migration 00005")
	}

	// Create a partition at 00004 to prove the migration adds the column to
	// partitions that already exist.
	var futureDay time.Time
	if err := pool.QueryRow(ctx, `SELECT ((now() AT TIME ZONE 'UTC')::date + 20)::date`).Scan(&futureDay); err != nil {
		t.Fatalf("future day: %v", err)
	}
	if _, err := pool.Exec(ctx, `SELECT hs_ensure_partitions($1::date, 1)`, futureDay); err != nil {
		t.Fatalf("hs_ensure_partitions future day: %v", err)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO public.items (id, name) VALUES (1, 'alpha')`); err != nil {
		t.Fatalf("insert item: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit item: %v", err)
	}

	var preTxid string
	var preCommit, preRows int64
	if err := pool.QueryRow(ctx, `SELECT txid::text, commit_no, row_count
		FROM hs_txn WHERE channel = 'demo'`).Scan(&preTxid, &preCommit, &preRows); err != nil {
		t.Fatalf("read pre-migration hs_txn: %v", err)
	}
	if preCommit <= 0 || preRows != 1 {
		t.Fatalf("pre-migration hs_txn = commit %d rows %d, want committed with 1 row", preCommit, preRows)
	}
	assertCount(t, pool, `SELECT count(*) FROM hs_outbox`, 1)

	before := time.Now().UTC()
	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up to 00005: %v", err)
	}
	after := time.Now().UTC()
	assertVersion(t, pool, 17)

	// Existing rows survive; their started_at is the migration time.
	var postTxid string
	var postCommit, postRows int64
	var startedAt time.Time
	if err := pool.QueryRow(ctx, `SELECT txid::text, commit_no, row_count, started_at
		FROM hs_txn WHERE channel = 'demo'`).Scan(&postTxid, &postCommit, &postRows, &startedAt); err != nil {
		t.Fatalf("read post-migration hs_txn: %v", err)
	}
	if postTxid != preTxid || postCommit != preCommit || postRows != preRows {
		t.Errorf("hs_txn row changed by migration: before txid=%s commit=%d rows=%d, after txid=%s commit=%d rows=%d",
			preTxid, preCommit, preRows, postTxid, postCommit, postRows)
	}
	if startedAt.Before(before.Add(-time.Second)) || startedAt.After(after.Add(time.Second)) {
		t.Errorf("pre-migration row started_at = %s, want migration time between %s and %s",
			startedAt, before, after)
	}
	assertCount(t, pool, `SELECT count(*) FROM hs_outbox`, 1)

	// Existing partitions and the DEFAULT partition inherit the column.
	var today time.Time
	if err := pool.QueryRow(ctx, `SELECT (now() AT TIME ZONE 'UTC')::date`).Scan(&today); err != nil {
		t.Fatalf("today: %v", err)
	}
	for _, table := range []string{
		"hs_txn_default",
		"hs_txn_" + today.Format("20060102"),
		"hs_txn_" + futureDay.Format("20060102"),
	} {
		if !columnExists(t, pool, table, "started_at") {
			t.Errorf("partition %s missing started_at", table)
		}
	}

	// Partitions created after the migration also have the column.
	laterDay := futureDay.AddDate(0, 0, 1)
	if _, err := pool.Exec(ctx, `SELECT hs_ensure_partitions($1::date, 1)`, laterDay); err != nil {
		t.Fatalf("hs_ensure_partitions later day: %v", err)
	}
	if part := "hs_txn_" + laterDay.Format("20060102"); !columnExists(t, pool, part, "started_at") {
		t.Errorf("new partition %s missing started_at", part)
	}

	// A new captured row records now(): the transaction start time, not the
	// time of the insert or commit.
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin 2: %v", err)
	}
	var txStart time.Time
	if err := tx.QueryRow(ctx, `SELECT now()`).Scan(&txStart); err != nil {
		t.Fatalf("tx start time: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT pg_sleep(0.05)`); err != nil {
		t.Fatalf("sleep: %v", err)
	}
	var beforeInsert time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&beforeInsert); err != nil {
		t.Fatalf("insert time: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO public.items (id, name) VALUES (2, 'beta')`); err != nil {
		t.Fatalf("insert beta: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit beta: %v", err)
	}

	var newStarted time.Time
	var newCommit int64
	if err := pool.QueryRow(ctx, `
		SELECT started_at, commit_no FROM hs_txn
		WHERE channel = 'demo' AND commit_no > $1
		ORDER BY commit_no LIMIT 1`, preCommit).Scan(&newStarted, &newCommit); err != nil {
		t.Fatalf("read new hs_txn: %v", err)
	}
	if !newStarted.Equal(txStart) {
		t.Errorf("new txn started_at = %s, want transaction start time %s", newStarted, txStart)
	}
	if !newStarted.Before(beforeInsert) {
		t.Errorf("new txn started_at = %s, want before insert time %s", newStarted, beforeInsert)
	}
}

// metaSchemaVersion reads hs_meta.schema_version ("" when absent).
func metaSchemaVersion(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	var v string
	if err := pool.QueryRow(context.Background(),
		`SELECT coalesce((SELECT value FROM hs_meta WHERE key = 'schema_version'), '')`).Scan(&v); err != nil {
		t.Fatalf("read hs_meta.schema_version: %v", err)
	}
	return v
}

func assertMetaSchemaVersion(t *testing.T, pool *pgxpool.Pool, want int64) {
	t.Helper()
	if got := metaSchemaVersion(t, pool); got != fmt.Sprint(want) {
		t.Fatalf("hs_meta.schema_version = %q, want %d", got, want)
	}
}

// TestUPG4_MigrateKeepsSchemaVersionMeta: spec section 10 step 6. hs_meta
// .schema_version equals the goose version after up, after down (lowered) and
// after up again, and an older value written by `admin init` at schema 4 is
// refreshed by the next up. Other hs_meta keys are untouched.
func TestUPG4_MigrateKeepsSchemaVersionMeta(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewDB(t)

	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up: %v", err)
	}
	assertVersion(t, pool, 17)
	assertMetaSchemaVersion(t, pool, 17)

	// up again is a no-op and stays correct.
	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up (second): %v", err)
	}
	assertMetaSchemaVersion(t, pool, 17)

	mustExec(t, pool, `INSERT INTO hs_meta (key, value) VALUES ('node_id', 'store1')`)

	// down lowers it, one step at a time.
	for _, want := range []int64{16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5} {
		if err := db.Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("migrate down: %v", err)
		}
		assertVersion(t, pool, want)
		assertMetaSchemaVersion(t, pool, want)
	}

	// `admin init` at schema 4 wrote "4"; up to current must refresh it.
	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up after down: %v", err)
	}
	assertVersion(t, pool, 17)
	assertMetaSchemaVersion(t, pool, 17)

	// A stale value (init at v4, then a binary that never synced the meta).
	mustExec(t, pool, `UPDATE hs_meta SET value = '4' WHERE key = 'schema_version'`)
	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up with stale meta: %v", err)
	}
	assertMetaSchemaVersion(t, pool, 17)

	var node string
	if err := pool.QueryRow(ctx, `SELECT value FROM hs_meta WHERE key = 'node_id'`).Scan(&node); err != nil || node != "store1" {
		t.Fatalf("node_id meta = %q, %v; want store1", node, err)
	}
	assertCount(t, pool, `SELECT count(*) FROM hs_meta WHERE key = 'schema_version'`, 1)

	// reset drops hs_meta entirely; it must not fail, and up recreates the value.
	if err := db.Migrate(ctx, pool, "reset"); err != nil {
		t.Fatalf("migrate reset: %v", err)
	}
	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up after reset: %v", err)
	}
	assertMetaSchemaVersion(t, pool, 17)
}

// TestUPG4_InitAtV4ThenUp: a database initialised at goose version 4
// (hs_meta.schema_version = 4 as written by the old `admin init`) and then
// migrated up with the current binary reports the current version.
func TestUPG4_InitAtV4ThenUp(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewDB(t)
	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up: %v", err)
	}
	for i := 0; i < 13; i++ {
		if err := db.Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("migrate down: %v", err)
		}
	}
	assertVersion(t, pool, 4)
	// What the previous release's `admin init` wrote.
	mustExec(t, pool, `INSERT INTO hs_meta (key, value) VALUES ('node_id', 'store1'), ('schema_version', '4')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)

	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up: %v", err)
	}
	assertVersion(t, pool, 17)
	assertMetaSchemaVersion(t, pool, 17)
}

// assertApplyingRoleChecked checks that hs_applying() honours
// hubsync.applying only for the recorded applying_role.
func assertApplyingRoleChecked(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var on, other bool
	if err := tx.QueryRow(ctx, `SELECT set_config('hubsync.applying', 'on', true) = 'on' AND hs_applying()`).Scan(&on); err != nil {
		t.Fatalf("hs_applying as applying role: %v", err)
	}
	if _, err := tx.Exec(ctx, `UPDATE hs_meta SET value = 'someone_else' WHERE key = 'applying_role'`); err != nil {
		t.Fatalf("change applying_role: %v", err)
	}
	if err := tx.QueryRow(ctx, `SELECT hs_applying()`).Scan(&other); err != nil {
		t.Fatalf("hs_applying after role change: %v", err)
	}
	if !on || other {
		t.Errorf("hs_applying() = %v for the recorded role and %v for another role, want true, false", on, other)
	}
}

// TestMigrate_00015SeedsPurgeWatermarkFromCursors covers migration
// 00015_purge_watermark_seed.sql: a fresh database has no watermark keys; an
// upgrade with cursors and no sentinel seeds the sentinel and a per-channel
// high-water baseline (highest cursor, capped at global oldest retained - 1);
// an existing sentinel is left untouched.
func TestMigrate_00015SeedsPurgeWatermarkFromCursors(t *testing.T) {
	ctx := context.Background()

	t.Run("fresh database", func(t *testing.T) {
		pool := testutil.NewDB(t)
		if err := db.Migrate(ctx, pool, "up"); err != nil {
			t.Fatalf("migrate up: %v", err)
		}
		assertVersion(t, pool, 17)
		assertCount(t, pool, `SELECT count(*) FROM hs_meta WHERE key LIKE 'purge_watermark%'`, 0)
	})

	t.Run("existing cursors", func(t *testing.T) {
		pool := testutil.NewDB(t)
		if err := db.Migrate(ctx, pool, "up"); err != nil {
			t.Fatalf("migrate up: %v", err)
		}
		if err := db.Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("migrate down 00017: %v", err)
		}
		if err := db.Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("migrate down 00016: %v", err)
		}
		if err := db.Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("migrate down to 14: %v", err)
		}
		assertVersion(t, pool, 14)
		mustExec(t, pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES
			('p1', 'trading', 5), ('p2', 'trading', 9),
			('p1', 'stale_zero', 0), ('p2', 'stale_zero', 12),
			('p1', 'catalog', 0), ('p2', 'catalog', 0),
			('p1', 'paused', 50), ('p2', 'paused', 3),
			('p1', 'capped', 100)`)
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin seed hs_txn: %v", err)
		}
		if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', '20', true)`); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("set seed commit_no: %v", err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO hs_txn (day, channel)
			VALUES ((now() AT TIME ZONE 'UTC')::date, 'seed')`); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("insert seed hs_txn: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit seed hs_txn: %v", err)
		}

		if err := db.Migrate(ctx, pool, "up"); err != nil {
			t.Fatalf("migrate up: %v", err)
		}
		assertVersion(t, pool, 17)
		want := map[string]string{
			"purge_watermark":            "1",
			"purge_watermark:trading":    "9",  // max cursor 9, cap 20-1 = 19
			"purge_watermark:stale_zero": "12", // abandoned 0 does not lower the seed
			"purge_watermark:catalog":    "0",  // all cursors zero
			"purge_watermark:paused":     "19", // max 50 capped at oldest 20 - 1
			"purge_watermark:capped":     "19", // 100 capped at oldest 20 - 1
		}
		assertCount(t, pool, `SELECT count(*) FROM hs_meta WHERE key LIKE 'purge_watermark%'`, len(want))
		for key, value := range want {
			if got := metaValue(t, pool, key); got != value {
				t.Errorf("%s = %q, want %q", key, got, value)
			}
		}
		assertCount(t, pool, `SELECT count(*) FROM hs_meta WHERE key = 'purge_watermark:missing'`, 0)

		// A later purge watermark is retained across down/up; 00015 Down is a
		// no-op and re-up sees the sentinel and does not reseed.
		mustExec(t, pool, `UPDATE hs_meta SET value = '7' WHERE key = 'purge_watermark:trading'`)
		if err := db.Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("migrate down 00017: %v", err)
		}
		assertVersion(t, pool, 16)
		if err := db.Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("migrate down 00016: %v", err)
		}
		assertVersion(t, pool, 15)
		if err := db.Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("migrate down 00015: %v", err)
		}
		assertVersion(t, pool, 14)
		if got := metaValue(t, pool, "purge_watermark:trading"); got != "7" {
			t.Fatalf("purge_watermark:trading after down = %q, want 7", got)
		}
		if err := db.Migrate(ctx, pool, "up"); err != nil {
			t.Fatalf("migrate up again: %v", err)
		}
		assertVersion(t, pool, 17)
		if got := metaValue(t, pool, "purge_watermark:trading"); got != "7" {
			t.Fatalf("purge_watermark:trading after re-up = %q, want 7", got)
		}
	})

	t.Run("no retained rows uses cursor", func(t *testing.T) {
		pool := testutil.NewDB(t)
		if err := db.Migrate(ctx, pool, "up"); err != nil {
			t.Fatalf("migrate up: %v", err)
		}
		if err := db.Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("migrate down 00017: %v", err)
		}
		if err := db.Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("migrate down 00016: %v", err)
		}
		if err := db.Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("migrate down to 14: %v", err)
		}
		mustExec(t, pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES
			('p1', 'empty', 2), ('p2', 'empty', 8)`)
		if err := db.Migrate(ctx, pool, "up"); err != nil {
			t.Fatalf("migrate up: %v", err)
		}
		if got := metaValue(t, pool, "purge_watermark:empty"); got != "8" {
			t.Fatalf("purge_watermark:empty = %q, want 8", got)
		}
	})

	t.Run("existing sentinel preserved", func(t *testing.T) {
		pool := testutil.NewDB(t)
		if err := db.Migrate(ctx, pool, "up"); err != nil {
			t.Fatalf("migrate up: %v", err)
		}
		if err := db.Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("migrate down 00017: %v", err)
		}
		if err := db.Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("migrate down 00016: %v", err)
		}
		if err := db.Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("migrate down to 14: %v", err)
		}
		mustExec(t, pool, `INSERT INTO hs_meta (key, value) VALUES
			('purge_watermark', '1'), ('purge_watermark:trading', '42')`)
		mustExec(t, pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES
			('p1', 'trading', 10), ('p1', 'catalog', 10)`)
		if err := db.Migrate(ctx, pool, "up"); err != nil {
			t.Fatalf("migrate up: %v", err)
		}
		if got := metaValue(t, pool, "purge_watermark:trading"); got != "42" {
			t.Fatalf("purge_watermark:trading = %q, want existing 42", got)
		}
		assertCount(t, pool, `SELECT count(*) FROM hs_meta WHERE key = 'purge_watermark:catalog'`, 0)
	})
}

// TestMigrate_ApplyingRefreshHardened covers migration 00016: the SECURITY
// DEFINER refresh and its hs_meta trigger use a fixed safe search_path and
// schema-qualified objects, so a hostile session search_path cannot shadow
// hs_meta or the generated hs_applying function.
func TestMigrate_ApplyingRefreshHardened(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")
	var currentRole string
	if err := pool.QueryRow(ctx, `SELECT current_user`).Scan(&currentRole); err != nil {
		t.Fatalf("current_user: %v", err)
	}

	var prosecdef bool
	var proconfig []string
	var prosrc, owner string
	if err := pool.QueryRow(ctx, `
		SELECT p.prosecdef, coalesce(p.proconfig, ARRAY[]::text[]), p.prosrc,
		       pg_get_userbyid(p.proowner)
		  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
		 WHERE n.nspname = 'public' AND p.proname = 'hs_applying_refresh' AND p.pronargs = 0`).
		Scan(&prosecdef, &proconfig, &prosrc, &owner); err != nil {
		t.Fatalf("read hs_applying_refresh: %v", err)
	}
	if !prosecdef {
		t.Error("hs_applying_refresh is not SECURITY DEFINER")
	}
	if owner != currentRole {
		t.Errorf("hs_applying_refresh owner = %q, want current user %q", owner, currentRole)
	}
	if !containsString(proconfig, "search_path=pg_catalog, pg_temp") {
		t.Errorf("hs_applying_refresh proconfig = %v, want search_path=pg_catalog, pg_temp", proconfig)
	}
	for _, want := range []string{"public.hs_meta", "public.hs_applying"} {
		if !strings.Contains(prosrc, want) {
			t.Errorf("hs_applying_refresh body does not qualify %s:\n%s", want, prosrc)
		}
	}

	var trigConfig []string
	var trigSrc string
	if err := pool.QueryRow(ctx, `
		SELECT coalesce(p.proconfig, ARRAY[]::text[]), p.prosrc
		  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
		 WHERE n.nspname = 'public' AND p.proname = 'hs_meta_applying_role_changed' AND p.pronargs = 0`).
		Scan(&trigConfig, &trigSrc); err != nil {
		t.Fatalf("read hs_meta_applying_role_changed: %v", err)
	}
	if !containsString(trigConfig, "search_path=pg_catalog, pg_temp") {
		t.Errorf("hs_meta_applying_role_changed proconfig = %v, want search_path=pg_catalog, pg_temp", trigConfig)
	}
	if !strings.Contains(trigSrc, "public.hs_applying_refresh") {
		t.Errorf("hs_meta_applying_role_changed body does not qualify public.hs_applying_refresh:\n%s", trigSrc)
	}

	// A hostile search_path with a shadow hs_meta must not influence the
	// regenerated hs_applying() function.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, q := range []string{
		`CREATE SCHEMA hs_shadow`,
		`CREATE TABLE hs_shadow.hs_meta (key text PRIMARY KEY, value text NOT NULL)`,
	} {
		if _, err := tx.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if _, err := tx.Exec(ctx, `INSERT INTO hs_shadow.hs_meta VALUES ('applying_role', $1)`, currentRole); err != nil {
		t.Fatalf("seed shadow hs_meta: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('search_path', 'hs_shadow, public', true)`); err != nil {
		t.Fatalf("set hostile search_path: %v", err)
	}
	if _, err := tx.Exec(ctx, `UPDATE public.hs_meta SET value = 'someone_else' WHERE key = 'applying_role'`); err != nil {
		t.Fatalf("update applying_role: %v", err)
	}
	var applied bool
	if err := tx.QueryRow(ctx, `SELECT set_config('hubsync.applying', 'on', true) = 'on' AND public.hs_applying()`).Scan(&applied); err != nil {
		t.Fatalf("call hs_applying under hostile search_path: %v", err)
	}
	if applied {
		t.Error("hs_applying() read the shadow hs_meta after refresh under hostile search_path")
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("rollback hostile search_path tx: %v", err)
	}

	// 00017 and 00016 Down/Up round-trip without losing the hardening on re-up.
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down 00017: %v", err)
	}
	assertVersion(t, pool, 16)
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down 00016: %v", err)
	}
	assertVersion(t, pool, 15)
	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up 00016 and 00017: %v", err)
	}
	assertVersion(t, pool, 17)
	var reConfig []string
	if err := pool.QueryRow(ctx, `
		SELECT coalesce(p.proconfig, ARRAY[]::text[])
		  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
		 WHERE n.nspname = 'public' AND p.proname = 'hs_applying_refresh' AND p.pronargs = 0`).
		Scan(&reConfig); err != nil {
		t.Fatalf("read hs_applying_refresh after re-up: %v", err)
	}
	if !containsString(reConfig, "search_path=pg_catalog, pg_temp") {
		t.Errorf("hs_applying_refresh proconfig after re-up = %v, want hardened search_path", reConfig)
	}
}

func containsString(items []string, want string) bool {
	for _, item := range items {
		if item == want {
			return true
		}
	}
	return false
}

// TestMigrate_DownBelow00007KeepsStatementCaptureWorking: rolling back past
// migration 00007 drops the fidelity helpers, but statement-mode trigger
// functions generated by newer releases still reference hs_fx_has,
// hs_fx_marker and hs_fx_key. Down must leave those functions compatible (as
// no-op pre-fidelity stubs) so statement-mode writes keep working until the
// binary's old capture install regenerates them, and re-applying 00007 must
// restore the real helpers.
func TestMigrate_DownBelow00007KeepsStatementCaptureWorking(t *testing.T) {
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
END $$;`, sqlLiteral("store1"))); err != nil {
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

	mustExec(t, pool, `CREATE TABLE public.items_stmt (
		id int PRIMARY KEY, f8 float8, j jsonb, note text NOT NULL)`)
	mustExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('demo')`)
	mustExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.items_stmt', 'demo', 'statement', ARRAY['id'])`)
	if err := admin.NewCaptureInstaller(pool).Install(ctx, "public.items_stmt"); err != nil {
		t.Fatalf("capture install: %v", err)
	}

	for {
		v, err := db.MigrationVersion(ctx, pool)
		if err != nil {
			t.Fatalf("MigrationVersion: %v", err)
		}
		if v <= 6 {
			break
		}
		if err := db.Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("migrate down from %d: %v", v, err)
		}
	}
	assertVersion(t, pool, 6)

	// Statement triggers must still capture inserts, updates and deletes with
	// the pre-fidelity plain to_jsonb images.
	if _, err := pool.Exec(ctx, `INSERT INTO public.items_stmt VALUES (1, '-0'::float8, 'null'::jsonb, 'a')`); err != nil {
		t.Fatalf("statement insert after rolling back below 00007: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE public.items_stmt SET note = 'b' WHERE id = 1`); err != nil {
		t.Fatalf("statement update after rolling back below 00007: %v", err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM public.items_stmt WHERE id = 1`); err != nil {
		t.Fatalf("statement delete after rolling back below 00007: %v", err)
	}
	var ops int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_outbox WHERE table_name = 'public.items_stmt'`).Scan(&ops); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if ops != 3 {
		t.Errorf("statement capture outbox rows below 00007 = %d, want 3", ops)
	}
	var keyed int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM hs_outbox
		 WHERE table_name = 'public.items_stmt'
		   AND row_data ? 'hubsync.row_text.v1.____________________________________________________'`).Scan(&keyed); err != nil {
		t.Fatalf("count fidelity markers: %v", err)
	}
	if keyed != 0 {
		t.Errorf("statement capture below 00007 wrote %d fidelity-marked rows, want plain pre-fidelity images", keyed)
	}

	// Re-applying 00007 replaces the compatibility stubs with the real
	// helpers and statement-mode delete fidelity works again.
	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up again: %v", err)
	}
	assertVersion(t, pool, 17)
	mustExec(t, pool, `DELETE FROM hs_outbox`)
	if _, err := pool.Exec(ctx, `INSERT INTO public.items_stmt VALUES (2, '-0'::float8, 'null'::jsonb, 'c')`); err != nil {
		t.Fatalf("insert after re-up: %v", err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM public.items_stmt WHERE id = 2`); err != nil {
		t.Fatalf("delete after re-up: %v", err)
	}
	var del string
	if err := pool.QueryRow(ctx, `
		SELECT row_data::text FROM hs_outbox
		 WHERE table_name = 'public.items_stmt' AND op = 'D'`).Scan(&del); err != nil {
		t.Fatalf("read delete row_data after re-up: %v", err)
	}
	if !strings.Contains(del, `"f8": "-0"`) || !strings.Contains(del, `hubsync.row_text.v1.`) {
		t.Errorf("delete row_data after re-up lacks fidelity: %s", del)
	}
}

func metaValue(t *testing.T, pool *pgxpool.Pool, key string) string {
	t.Helper()
	var v string
	if err := pool.QueryRow(context.Background(),
		`SELECT coalesce((SELECT value FROM hs_meta WHERE key = $1), '')`, key).Scan(&v); err != nil {
		t.Fatalf("read hs_meta %s: %v", key, err)
	}
	return v
}

// TestMigrationVersion_DoesNotCreateTable: reading the migration version must
// be read-only. goose.NewProvider/GetDBVersion creates and seeds
// goose_db_version on an unmigrated database, which fails with "cannot
// execute CREATE TABLE in a read-only transaction" on a read-only role or
// standby and mutates a writable fresh database during `admin migrate status`.
// A missing goose_db_version table means version 0, like doctor reports.
func TestMigrationVersion_DoesNotCreateTable(t *testing.T) {
	ctx := context.Background()

	t.Run("writable fresh database", func(t *testing.T) {
		pool := testutil.NewDB(t)
		v, err := db.MigrationVersion(ctx, pool)
		if err != nil {
			t.Fatalf("MigrationVersion: %v", err)
		}
		if v != 0 {
			t.Fatalf("MigrationVersion = %d, want 0", v)
		}
		var exists bool
		if err := pool.QueryRow(ctx,
			`SELECT to_regclass('public.goose_db_version') IS NOT NULL`).Scan(&exists); err != nil {
			t.Fatalf("check goose_db_version: %v", err)
		}
		if exists {
			t.Error("MigrationVersion created goose_db_version on a fresh database")
		}
	})

	t.Run("read-only fresh database", func(t *testing.T) {
		base := testutil.NewDB(t)
		u, err := url.Parse(testutil.DSN(t, base))
		if err != nil {
			t.Fatalf("parse dsn: %v", err)
		}
		q := u.Query()
		q.Set("options", "-c default_transaction_read_only=on")
		u.RawQuery = strings.ReplaceAll(q.Encode(), "+", "%20")
		roPool, err := db.NewPool(ctx, u.String(), db.PoolOptions{WithoutStage: true})
		if err != nil {
			t.Fatalf("NewPool read-only: %v", err)
		}
		t.Cleanup(roPool.Close)
		v, err := db.MigrationVersion(ctx, roPool)
		if err != nil {
			t.Fatalf("MigrationVersion on read-only fresh database: %v", err)
		}
		if v != 0 {
			t.Fatalf("MigrationVersion = %d, want 0", v)
		}
	})

	t.Run("migrated database", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, "store1")
		v, err := db.MigrationVersion(ctx, pool)
		if err != nil {
			t.Fatalf("MigrationVersion: %v", err)
		}
		if v != 17 {
			t.Fatalf("MigrationVersion = %d, want 17", v)
		}
	})
}
