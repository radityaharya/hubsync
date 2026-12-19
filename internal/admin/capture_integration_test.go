//go:build integration

package admin_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/db"
	"hubsync/internal/testutil"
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
	ctx := context.Background()
	inst := admin.NewCaptureInstaller(pool)

	t.Run("missing relation is an error", func(t *testing.T) {
		err := inst.Remove(ctx, "public.missing")
		if err == nil {
			t.Fatal("Remove on missing relation succeeded, want error")
		}
		if !strings.Contains(err.Error(), "does not exist") {
			t.Errorf("Remove missing relation error = %q, want it to say the table does not exist", err.Error())
		}
	})

	t.Run("existing unregistered table with nothing installed is a no-op", func(t *testing.T) {
		captureExec(t, pool, `CREATE TABLE public.unregistered (id int PRIMARY KEY, name text)`)
		if err := inst.Remove(ctx, "public.unregistered"); err != nil {
			t.Fatalf("Remove on existing unregistered table: %v", err)
		}
		if n := captureTriggerCount(t, pool, "public", "unregistered"); n != 0 {
			t.Errorf("capture triggers after no-op Remove = %d, want 0", n)
		}
	})

	t.Run("registered table whose relation is missing", func(t *testing.T) {
		captureExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('trading')`)
		captureExec(t, pool,
			`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
			 VALUES ('public.gone', 'trading', 'row', ARRAY['id'])`)
		err := inst.Remove(ctx, "public.gone")
		if err == nil || !strings.Contains(err.Error(), "does not exist") {
			t.Fatalf("Remove registered table whose relation is missing = %v, want does not exist error", err)
		}
	})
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

func TestPGCaptureInstaller_TriggersEnabledAlwaysAndVerifyFlagsOriginOnly(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	captureExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('trading')`)
	captureExec(t, pool, `CREATE TABLE public.items (id int PRIMARY KEY, name text)`)
	captureExec(t, pool,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES ('public.items', 'trading', 'row', ARRAY['id'])`)

	inst := admin.NewCaptureInstaller(pool)
	if err := inst.Install(ctx, "public.items"); err != nil {
		t.Fatalf("Install: %v", err)
	}
	rows, err := pool.Query(ctx, `
		SELECT t.tgname, t.tgenabled::text
		  FROM pg_trigger t
		  JOIN pg_class c ON c.oid = t.tgrelid
		  JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE n.nspname = 'public' AND c.relname = 'items' AND NOT t.tgisinternal
		   AND t.tgname IN ('hs_cap_row', 'hs_no_truncate')`)
	if err != nil {
		t.Fatalf("query triggers: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name, state string
		if err := rows.Scan(&name, &state); err != nil {
			t.Fatalf("scan trigger: %v", err)
		}
		if state != "A" {
			t.Errorf("%s tgenabled = %q, want A", name, state)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}

	captureExec(t, pool, `ALTER TABLE public.items ENABLE TRIGGER hs_no_truncate`)
	drifts, err := inst.Verify(ctx)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	found := false
	for _, d := range drifts {
		if d.Table == "public.items" && d.Kind == "trigger_disabled" &&
			strings.Contains(d.Detail, "hs_no_truncate") && strings.Contains(d.Detail, "tgenabled=O") {
			found = true
		}
	}
	if !found {
		t.Errorf("Verify drifts = %+v, want trigger_disabled for tgenabled=O", drifts)
	}
}

func TestPGCaptureInstaller_VerifyFlagsReplicationRoleDefaults(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	captureExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('trading')`)
	captureExec(t, pool, `CREATE TABLE public.items (id int PRIMARY KEY, name text)`)
	captureExec(t, pool,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES ('public.items', 'trading', 'row', ARRAY['id'])`)
	inst := admin.NewCaptureInstaller(pool)
	if err := inst.Install(ctx, "public.items"); err != nil {
		t.Fatalf("Install: %v", err)
	}

	var dbName string
	if err := pool.QueryRow(ctx, `SELECT current_database()`).Scan(&dbName); err != nil {
		t.Fatalf("current_database: %v", err)
	}
	role := dbName + "_repl"
	roleIdent := pgx.Identifier{role}.Sanitize()
	captureExec(t, pool, `CREATE ROLE `+roleIdent)
	defer func() {
		_, _ = pool.Exec(ctx, `ALTER ROLE `+roleIdent+` RESET session_replication_role`)
		_, _ = pool.Exec(ctx, `DROP ROLE IF EXISTS `+roleIdent)
	}()
	captureExec(t, pool, `ALTER ROLE `+roleIdent+` SET session_replication_role = replica`)

	drifts, err := inst.Verify(ctx)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	foundRole := false
	for _, d := range drifts {
		if d.Kind == "session_replication_role" && strings.Contains(d.Detail, role) && strings.Contains(d.Detail, "replica") {
			foundRole = true
		}
	}
	if !foundRole {
		t.Errorf("Verify drifts = %+v, want session_replication_role drift for role %s", drifts, role)
	}

	captureExec(t, pool, `ALTER ROLE `+roleIdent+` RESET session_replication_role`)
	dbIdent := pgx.Identifier{dbName}.Sanitize()
	captureExec(t, pool, `ALTER DATABASE `+dbIdent+` SET session_replication_role = replica`)
	defer func() {
		_, _ = pool.Exec(ctx, `ALTER DATABASE `+dbIdent+` RESET session_replication_role`)
	}()
	drifts, err = inst.Verify(ctx)
	if err != nil {
		t.Fatalf("Verify after database default: %v", err)
	}
	foundDB := false
	for _, d := range drifts {
		if d.Kind == "session_replication_role" && strings.Contains(d.Detail, dbName) && strings.Contains(d.Detail, "replica") {
			foundDB = true
		}
	}
	if !foundDB {
		t.Errorf("Verify drifts = %+v, want session_replication_role drift for database %s", drifts, dbName)
	}
}

func TestCaptureTriggersFireInReplicaRole(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()
	captureExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('shared')`)
	captureExec(t, pool, `CREATE TABLE public.replica_items (
		id int PRIMARY KEY, name text NOT NULL,
		updated_at timestamptz NOT NULL, updated_by text NOT NULL, deleted_at timestamptz)`)
	captureExec(t, pool,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		 VALUES ('public.replica_items', 'shared', 'row', ARRAY['id'])`)
	captureExec(t, pool,
		`INSERT INTO hs_route (table_name, from_group, to_group, lww)
		 VALUES ('public.replica_items', 'store', 'hub', true)`)

	inst := admin.NewCaptureInstaller(pool)
	if err := inst.Install(ctx, "public.replica_items"); err != nil {
		t.Fatalf("Install: %v", err)
	}

	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL session_replication_role = replica`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO public.replica_items (id, name, updated_at, updated_by)
			VALUES (1, 'a', '2000-01-01T00:00:00Z', 'caller')`)
		return err
	})
	if err != nil {
		t.Fatalf("insert in replica role: %v", err)
	}
	var n int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM hs_outbox
		 WHERE table_name = 'public.replica_items' AND op = 'I'`).Scan(&n); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if n != 1 {
		t.Errorf("outbox rows captured in replica role = %d, want 1", n)
	}
	var updatedBy string
	var stamped bool
	if err := pool.QueryRow(ctx, `
		SELECT updated_by, updated_at > '2000-01-01T00:00:00Z'
		  FROM public.replica_items WHERE id = 1`).Scan(&updatedBy, &stamped); err != nil {
		t.Fatalf("read touched row: %v", err)
	}
	if updatedBy != "store-017" || !stamped {
		t.Errorf("touch in replica role = (%q, %v), want (store-017, true)", updatedBy, stamped)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin truncate: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SET LOCAL session_replication_role = replica`); err != nil {
		t.Fatalf("set replica for truncate: %v", err)
	}
	if _, err := tx.Exec(ctx, `TRUNCATE public.replica_items`); err == nil {
		t.Fatal("TRUNCATE in replica role succeeded, want block_truncate error")
	} else if !strings.Contains(err.Error(), "TRUNCATE is not allowed") {
		t.Errorf("TRUNCATE error = %q, want hs_block_truncate error", err.Error())
	}

	err = db.InTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL session_replication_role = replica`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO public.replica_items (id, name, updated_at, updated_by)
			VALUES (2, 'b', '2001-02-03T04:05:06Z', 'incoming')`)
		return err
	})
	if err != nil {
		t.Fatalf("applying insert in replica role: %v", err)
	}
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM hs_outbox
		 WHERE table_name = 'public.replica_items'`).Scan(&n); err != nil {
		t.Fatalf("count outbox after applying: %v", err)
	}
	if n != 1 {
		t.Errorf("outbox rows after applying insert = %d, want 1 (no new capture)", n)
	}
	if err := pool.QueryRow(ctx, `
		SELECT updated_by FROM public.replica_items WHERE id = 2`).Scan(&updatedBy); err != nil {
		t.Fatalf("read incoming row: %v", err)
	}
	if updatedBy != "incoming" {
		t.Errorf("applying touch updated_by = %q, want incoming", updatedBy)
	}
}

func TestApplyingGuardRoleCheck(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()
	captureExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('shared')`)
	captureExec(t, pool, `CREATE TABLE public.apply_guard (
		id int PRIMARY KEY, name text NOT NULL,
		updated_at timestamptz NOT NULL, updated_by text NOT NULL, deleted_at timestamptz)`)
	captureExec(t, pool,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		 VALUES ('public.apply_guard', 'shared', 'row', ARRAY['id'])`)
	captureExec(t, pool,
		`INSERT INTO hs_route (table_name, from_group, to_group, lww)
		 VALUES ('public.apply_guard', 'store', 'hub', true)`)

	inst := admin.NewCaptureInstaller(pool)
	if err := inst.Install(ctx, "public.apply_guard"); err != nil {
		t.Fatalf("Install: %v", err)
	}
	var dbName string
	if err := pool.QueryRow(ctx, `SELECT current_database()`).Scan(&dbName); err != nil {
		t.Fatalf("current_database: %v", err)
	}
	role := dbName + "_attacker"
	roleIdent := pgx.Identifier{role}.Sanitize()
	captureExec(t, pool, `CREATE ROLE `+roleIdent+` SUPERUSER`)
	defer func() { _, _ = pool.Exec(ctx, `DROP ROLE IF EXISTS `+roleIdent) }()

	t.Run("hubsync role may apply without capture", func(t *testing.T) {
		err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `INSERT INTO public.apply_guard (id, name, updated_at, updated_by)
				VALUES (1, 'incoming', '2001-02-03T04:05:06Z', 'incoming')`)
			return err
		})
		if err != nil {
			t.Fatalf("allowed applying insert: %v", err)
		}
		var outbox int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_outbox WHERE table_name = 'public.apply_guard' AND pk = '{"id":1}'::jsonb`).Scan(&outbox); err != nil {
			t.Fatalf("count outbox: %v", err)
		}
		if outbox != 0 {
			t.Errorf("outbox rows for allowed applying insert = %d, want 0", outbox)
		}
		var updatedBy string
		if err := pool.QueryRow(ctx, `SELECT updated_by FROM public.apply_guard WHERE id = 1`).Scan(&updatedBy); err != nil {
			t.Fatalf("read row: %v", err)
		}
		if updatedBy != "incoming" {
			t.Errorf("updated_by for allowed applying insert = %q, want incoming", updatedBy)
		}
	})

	t.Run("non-hubsync role cannot skip capture or touch", func(t *testing.T) {
		err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `SET LOCAL ROLE `+roleIdent); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `INSERT INTO public.apply_guard (id, name, updated_at, updated_by)
				VALUES (2, 'local', '2000-01-01T00:00:00Z', 'caller')`)
			return err
		})
		if err != nil {
			t.Fatalf("non-hubsync applying insert: %v", err)
		}
		var outbox int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_outbox WHERE table_name = 'public.apply_guard' AND pk = '{"id":2}'::jsonb`).Scan(&outbox); err != nil {
			t.Fatalf("count outbox: %v", err)
		}
		if outbox != 1 {
			t.Errorf("outbox rows for non-hubsync applying insert = %d, want 1 (capture must not be skipped)", outbox)
		}
		var updatedBy string
		if err := pool.QueryRow(ctx, `SELECT updated_by FROM public.apply_guard WHERE id = 2`).Scan(&updatedBy); err != nil {
			t.Fatalf("read row: %v", err)
		}
		if updatedBy != "store-017" {
			t.Errorf("updated_by for non-hubsync applying insert = %q, want store-017 (touch must stamp)", updatedBy)
		}

		// UPDATE goes through the monotonic hs_touch (migration 00010); it
		// must still stamp for a role that is not the recorded applying_role.
		err = db.InTx(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `SET LOCAL ROLE `+roleIdent); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `UPDATE public.apply_guard
				SET name = 'forged', updated_at = '1999-01-01T00:00:00Z', updated_by = 'forger' WHERE id = 2`)
			return err
		})
		if err != nil {
			t.Fatalf("non-hubsync applying update: %v", err)
		}
		var stampedOld bool
		if err := pool.QueryRow(ctx, `SELECT updated_by, updated_at < '2000-01-02'::timestamptz FROM public.apply_guard WHERE id = 2`).Scan(&updatedBy, &stampedOld); err != nil {
			t.Fatalf("read updated row: %v", err)
		}
		if updatedBy != "store-017" || stampedOld {
			t.Errorf("non-hubsync applying update kept forged stamp (updated_by=%q, old=%v), want hs_touch to stamp store-017 now", updatedBy, stampedOld)
		}
	})

	t.Run("non-hubsync role cannot bypass truncate or LWW delete guards", func(t *testing.T) {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, `SET LOCAL ROLE `+roleIdent); err != nil {
			t.Fatalf("set role: %v", err)
		}
		if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
			t.Fatalf("set applying: %v", err)
		}
		if _, err := tx.Exec(ctx, `TRUNCATE public.apply_guard`); err == nil {
			t.Fatal("TRUNCATE succeeded for non-hubsync role with applying=on, want error")
		} else if !strings.Contains(err.Error(), "TRUNCATE is not allowed") {
			t.Errorf("TRUNCATE error = %q, want hs_block_truncate error", err.Error())
		}
		_ = tx.Rollback(ctx)

		tx, err = pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin delete: %v", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, `SET LOCAL ROLE `+roleIdent); err != nil {
			t.Fatalf("set role: %v", err)
		}
		if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
			t.Fatalf("set applying: %v", err)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM public.apply_guard WHERE id = 2`); err == nil {
			t.Fatal("hard DELETE succeeded for non-hubsync role with applying=on, want error")
		} else if !strings.Contains(err.Error(), "hard DELETE on last-write-wins table") {
			t.Errorf("DELETE error = %q, want LWW no-delete error", err.Error())
		}
	})

	t.Run("old install without applying_role falls back to allowing any role", func(t *testing.T) {
		captureExec(t, pool, `DELETE FROM hs_meta WHERE key = 'applying_role'`)
		err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `SET LOCAL ROLE `+roleIdent); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `INSERT INTO public.apply_guard (id, name, updated_at, updated_by)
				VALUES (3, 'legacy', '2001-02-03T04:05:06Z', 'incoming')`)
			return err
		})
		if err != nil {
			t.Fatalf("legacy fallback insert: %v", err)
		}
		var outbox int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_outbox WHERE table_name = 'public.apply_guard' AND pk = '{"id":3}'::jsonb`).Scan(&outbox); err != nil {
			t.Fatalf("count outbox: %v", err)
		}
		if outbox != 0 {
			t.Errorf("outbox rows for legacy fallback = %d, want 0 (old behaviour)", outbox)
		}
	})
}

// TestMigration00009_UpgradesExistingTriggers simulates an old install with
// installed capture triggers and an existing node_id: down/up of 00017, 00016, 00015, 00014, 00013, 00012, 00011, 00010 and 00009 leaves
// the old install's applying_role fallback (missing key) but upgrades every
// existing trigger to ENABLE ALWAYS.
func TestMigration00009_UpgradesExistingTriggers(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()
	captureExec(t, pool, `INSERT INTO hs_meta (key, value) VALUES ('node_id', 'store-017')`)
	captureExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('trading')`)
	captureExec(t, pool, `CREATE TABLE public.items (id int PRIMARY KEY, name text)`)
	captureExec(t, pool, `CREATE TABLE public.items_stmt (id int PRIMARY KEY, name text)`)
	captureExec(t, pool,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		 VALUES ('public.items', 'trading', 'row', ARRAY['id']),
		        ('public.items_stmt', 'trading', 'statement', ARRAY['id'])`)
	inst := admin.NewCaptureInstaller(pool)
	if err := inst.Install(ctx, "public.items"); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if err := inst.Install(ctx, "public.items_stmt"); err != nil {
		t.Fatalf("Install statement: %v", err)
	}
	for _, v := range []string{"00017", "00016", "00015", "00014", "00013", "00012", "00011", "00010", "00009"} {
		if err := db.Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("migrate down %s: %v", v, err)
		}
	}
	var state string
	if err := pool.QueryRow(ctx, `
		SELECT tgenabled::text FROM pg_trigger
		 WHERE tgrelid = 'public.items'::regclass AND tgname = 'hs_no_truncate'`).Scan(&state); err != nil {
		t.Fatalf("read tgenabled after down: %v", err)
	}
	if state != "O" {
		t.Fatalf("hs_no_truncate tgenabled after down = %q, want O", state)
	}
	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up 00009 to 00017: %v", err)
	}
	var notAlways int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM pg_trigger t
		  JOIN pg_class c ON c.oid = t.tgrelid
		  JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE n.nspname = 'public' AND c.relname = 'items' AND NOT t.tgisinternal
		   AND t.tgname IN ('hs_cap_row', 'hs_no_truncate')
		   AND t.tgenabled <> 'A'`).Scan(&notAlways); err != nil {
		t.Fatalf("count triggers not always: %v", err)
	}
	if notAlways != 0 {
		t.Errorf("%d trigger(s) not ENABLE ALWAYS after migration up", notAlways)
	}
	var stmtGuard bool
	if err := pool.QueryRow(ctx, `
		SELECT prosrc LIKE '%IF public.hs_applying() THEN RETURN NULL; END IF;%'
		       OR prosrc LIKE '%IF hs_applying() THEN RETURN NULL; END IF;%'
		  FROM pg_proc
		 WHERE proname = 'hs_cap_items_stmt_ins'`).Scan(&stmtGuard); err != nil {
		t.Fatalf("read statement function guard: %v", err)
	}
	if !stmtGuard {
		t.Errorf("statement-mode generated function was not upgraded to hs_applying()")
	}
	var hasRole bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM hs_meta WHERE key = 'applying_role')`).Scan(&hasRole); err != nil {
		t.Fatalf("check applying_role: %v", err)
	}
	if hasRole {
		t.Errorf("existing install gained applying_role during migration; old installs should fall back until admin init is re-run")
	}
}

// TestPGCaptureInstaller_ModeChangeReplacesOldTriggers: changing a table's
// hs_table.capture_mode and re-running capture install (which is what the
// agent config reconciler and `capture install --all` do) must replace the
// triggers of the old mode with the triggers of the new mode. Leaving both
// sets installed captures every write twice, makes capture verify report
// mode_mismatch, and keeps the statement-mode immutable-primary-key check
// alive after a switch back to row mode.
func TestPGCaptureInstaller_ModeChangeReplacesOldTriggers(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()
	captureExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('trading')`)
	captureExec(t, pool, `CREATE TABLE public.items (id int PRIMARY KEY, name text)`)
	captureExec(t, pool,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		 VALUES ('public.items', 'trading', 'row', ARRAY['id'])`)
	inst := admin.NewCaptureInstaller(pool)

	if err := inst.Install(ctx, "public.items"); err != nil {
		t.Fatalf("Install row: %v", err)
	}
	captureExec(t, pool, `UPDATE hs_table SET capture_mode = 'statement' WHERE table_name = 'public.items'`)
	if err := inst.Install(ctx, "public.items"); err != nil {
		t.Fatalf("Install statement: %v", err)
	}
	drifts, err := inst.Verify(ctx)
	if err != nil {
		t.Fatalf("Verify statement: %v", err)
	}
	if len(drifts) != 0 {
		t.Fatalf("Verify after row->statement = %+v, want clean", drifts)
	}
	if n := captureTriggerCount(t, pool, "public", "items"); n != 4 {
		t.Errorf("capture triggers after row->statement = %d, want 4 (ins, upd, del, no_truncate)", n)
	}

	captureExec(t, pool, `INSERT INTO public.items VALUES (1, 'a')`)
	var outboxRows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_outbox WHERE table_name = 'public.items'`).Scan(&outboxRows); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if outboxRows != 1 {
		t.Errorf("outbox rows for one insert after row->statement = %d, want 1", outboxRows)
	}
	captureExec(t, pool, `DELETE FROM public.items`)
	captureExec(t, pool, `DELETE FROM hs_outbox`)

	captureExec(t, pool, `UPDATE hs_table SET capture_mode = 'row' WHERE table_name = 'public.items'`)
	if err := inst.Install(ctx, "public.items"); err != nil {
		t.Fatalf("Install row again: %v", err)
	}
	drifts, err = inst.Verify(ctx)
	if err != nil {
		t.Fatalf("Verify row: %v", err)
	}
	if len(drifts) != 0 {
		t.Fatalf("Verify after statement->row = %+v, want clean", drifts)
	}
	if n := captureTriggerCount(t, pool, "public", "items"); n != 2 {
		t.Errorf("capture triggers after statement->row = %d, want 2 (row, no_truncate)", n)
	}
	// A primary-key update is allowed in row mode; a leftover statement
	// trigger would still reject it.
	if _, err := pool.Exec(ctx, `INSERT INTO public.items VALUES (1, 'a')`); err != nil {
		t.Fatalf("insert after statement->row: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE public.items SET id = 2 WHERE id = 1`); err != nil {
		t.Fatalf("primary-key update after statement->row: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_outbox WHERE table_name = 'public.items'`).Scan(&outboxRows); err != nil {
		t.Fatalf("count outbox after mode round trip: %v", err)
	}
	if outboxRows != 3 {
		t.Errorf("outbox rows after insert + key change in row mode = %d, want 3", outboxRows)
	}
}
