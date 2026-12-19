//go:build integration

package capture_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/testutil"
)

func hardeningExec(t *testing.T, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func hardeningInstall(t *testing.T, pool *pgxpool.Pool, schema, name, mode string, pkCols []string) {
	t.Helper()
	ctx := context.Background()
	canonical := schema + "." + name
	hardeningExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('trading') ON CONFLICT DO NOTHING`)
	if _, err := pool.Exec(ctx, `
		INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ($1, 'trading', $2, $3)`, canonical, mode, pkCols); err != nil {
		t.Fatalf("register %s: %v", canonical, err)
	}
	if err := admin.NewCaptureInstaller(pool).Install(ctx, canonical); err != nil {
		t.Fatalf("install capture on %s: %v", canonical, err)
	}
}

// TestCapture_SearchPathAndTempTablesHardening: capture trigger functions run
// in the application session, whose search_path and temp schema the app role
// controls. A temp table hs_outbox or hs_txn (TEMP is granted by default) or a
// hostile schema with hs_applying() placed before public must not divert the
// capture write or replace the hubsync.applying check. Capture must keep
// writing public.hs_outbox/public.hs_txn and must still honour
// hubsync.applying = on for the recorded applying role.
func TestCapture_SearchPathAndTempTablesHardening(t *testing.T) {
	ctx := context.Background()

	for _, mode := range []string{"row", "statement"} {
		mode := mode
		t.Run(mode+"/temp tables shadow control tables", func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, "store1")
			table := "hostile_tmp_" + mode
			hardeningExec(t, pool, fmt.Sprintf(`CREATE TABLE public.%s (id int PRIMARY KEY, name text)`, table))
			hardeningInstall(t, pool, "public", table, mode, []string{"id"})

			conn, err := pool.Acquire(ctx)
			if err != nil {
				t.Fatalf("acquire: %v", err)
			}
			defer conn.Release()
			for _, q := range []string{
				`CREATE TEMP TABLE hs_outbox (channel text, origin text, table_name text, op char(1), pk jsonb, row_data jsonb)`,
				`CREATE TEMP TABLE hs_txn (channel text)`,
			} {
				if _, err := conn.Exec(ctx, q); err != nil {
					t.Fatalf("create shadow temp table: %v", err)
				}
			}

			tx, err := conn.Begin(ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			if _, err := tx.Exec(ctx, `SET LOCAL search_path = public`); err != nil {
				_ = tx.Rollback(ctx)
				t.Fatalf("set search_path: %v", err)
			}
			if _, err := tx.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, name) VALUES (1, 'a')`, table)); err != nil {
				_ = tx.Rollback(ctx)
				t.Fatalf("insert: %v", err)
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("commit: %v", err)
			}

			var realOutbox, realTxn, tempOutbox, tempTxn int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM public.hs_outbox WHERE table_name = $1`, "public."+table).Scan(&realOutbox); err != nil {
				t.Fatalf("count real hs_outbox: %v", err)
			}
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM public.hs_txn WHERE channel = 'trading' AND commit_no IS NOT NULL`).Scan(&realTxn); err != nil {
				t.Fatalf("count real hs_txn: %v", err)
			}
			if err := conn.QueryRow(ctx, `SELECT count(*) FROM pg_temp.hs_outbox`).Scan(&tempOutbox); err != nil {
				t.Fatalf("count temp hs_outbox: %v", err)
			}
			if err := conn.QueryRow(ctx, `SELECT count(*) FROM pg_temp.hs_txn`).Scan(&tempTxn); err != nil {
				t.Fatalf("count temp hs_txn: %v", err)
			}
			if realOutbox != 1 {
				t.Errorf("real public.hs_outbox rows = %d, want 1 (temp hs_outbox rows = %d)", realOutbox, tempOutbox)
			}
			if realTxn != 1 {
				t.Errorf("real public.hs_txn rows = %d, want 1 (temp hs_txn rows = %d)", realTxn, tempTxn)
			}
			if tempOutbox != 0 || tempTxn != 0 {
				t.Errorf("shadow temp tables captured rows: hs_outbox=%d hs_txn=%d, want 0/0", tempOutbox, tempTxn)
			}
		})

		t.Run(mode+"/hostile schema hs_applying cannot skip capture", func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, "store1")
			table := "hostile_skip_" + mode
			hardeningExec(t, pool, fmt.Sprintf(`CREATE TABLE public.%s (id int PRIMARY KEY, name text)`, table))
			hardeningInstall(t, pool, "public", table, mode, []string{"id"})
			hardeningExec(t, pool, `CREATE SCHEMA evil`)
			hardeningExec(t, pool, `CREATE FUNCTION evil.hs_applying() RETURNS boolean LANGUAGE sql STABLE AS 'SELECT true'`)

			conn, err := pool.Acquire(ctx)
			if err != nil {
				t.Fatalf("acquire: %v", err)
			}
			defer conn.Release()
			tx, err := conn.Begin(ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			if _, err := tx.Exec(ctx, `SET LOCAL search_path = evil, public`); err != nil {
				_ = tx.Rollback(ctx)
				t.Fatalf("set hostile search_path: %v", err)
			}
			if _, err := tx.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, name) VALUES (1, 'a')`, table)); err != nil {
				_ = tx.Rollback(ctx)
				t.Fatalf("insert: %v", err)
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("commit: %v", err)
			}
			var realOutbox int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM public.hs_outbox WHERE table_name = $1`, "public."+table).Scan(&realOutbox); err != nil {
				t.Fatalf("count real hs_outbox: %v", err)
			}
			if realOutbox != 1 {
				t.Errorf("real public.hs_outbox rows under evil.hs_applying()=true = %d, want 1", realOutbox)
			}
		})

		t.Run(mode+"/hostile schema hs_applying cannot defeat applying=on", func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, "store1")
			table := "hostile_apply_" + mode
			hardeningExec(t, pool, fmt.Sprintf(`CREATE TABLE public.%s (id int PRIMARY KEY, name text)`, table))
			hardeningInstall(t, pool, "public", table, mode, []string{"id"})
			hardeningExec(t, pool, `CREATE SCHEMA evil`)
			hardeningExec(t, pool, `CREATE FUNCTION evil.hs_applying() RETURNS boolean LANGUAGE sql STABLE AS 'SELECT false'`)

			conn, err := pool.Acquire(ctx)
			if err != nil {
				t.Fatalf("acquire: %v", err)
			}
			defer conn.Release()
			tx, err := conn.Begin(ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			for _, q := range []string{
				`SET LOCAL search_path = evil, public`,
				`SELECT set_config('hubsync.applying', 'on', true)`,
				fmt.Sprintf(`INSERT INTO public.%s (id, name) VALUES (1, 'incoming')`, table),
			} {
				if _, err := tx.Exec(ctx, q); err != nil {
					_ = tx.Rollback(ctx)
					t.Fatalf("%s: %v", q, err)
				}
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("commit: %v", err)
			}
			var realOutbox int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM public.hs_outbox WHERE table_name = $1`, "public."+table).Scan(&realOutbox); err != nil {
				t.Fatalf("count real hs_outbox: %v", err)
			}
			if realOutbox != 0 {
				t.Errorf("real public.hs_outbox rows while hubsync.applying=on under evil.hs_applying()=false = %d, want 0", realOutbox)
			}
		})
	}
}

// TestCapture_StandardStringsOffBackslashNames: generated statement-mode
// functions embed column names, table names and channel names as string
// literals inside dollar-quoted PL/pgSQL bodies. The body is parsed on first
// execution in the application session, so with standard_conforming_strings=off
// a legal identifier containing a backslash used to be parsed as an escape
// (a trailing backslash escaped the closing quote) or changed the captured
// table name. Generated functions must pin standard_conforming_strings=on so
// capture works under a session default of off, in both modes.
func TestCapture_StandardStringsOffBackslashNames(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"row", "statement"} {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			base := testutil.NewMigratedDB(t, "store1")
			const (
				tableName = `back\table`
				colName   = `key\`
			)
			tableIdent := pgx.Identifier{"public", tableName}.Sanitize()
			colIdent := pgx.Identifier{colName}.Sanitize()
			hardeningExec(t, base, fmt.Sprintf(`CREATE TABLE %s (%s int PRIMARY KEY, v text)`, tableIdent, colIdent))
			hardeningExec(t, base, `INSERT INTO hs_channel (channel) VALUES ('trading')`)
			if _, err := base.Exec(ctx, `
				INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
				VALUES ($1, 'trading', $2, ARRAY[$3::text])`, "public."+tableName, mode, colName); err != nil {
				t.Fatalf("register table: %v", err)
			}
			if err := admin.NewCaptureInstaller(base).Install(ctx, "public."+tableName); err != nil {
				t.Fatalf("install capture: %v", err)
			}

			cfg, err := pgxpool.ParseConfig(testutil.DSN(t, base))
			if err != nil {
				t.Fatalf("parse dsn: %v", err)
			}
			cfg.ConnConfig.RuntimeParams["standard_conforming_strings"] = "off"
			offPool, err := pgxpool.NewWithConfig(ctx, cfg)
			if err != nil {
				t.Fatalf("open off-mode pool: %v", err)
			}
			defer offPool.Close()
			var setting string
			if err := offPool.QueryRow(ctx, `SHOW standard_conforming_strings`).Scan(&setting); err != nil {
				t.Fatalf("show standard_conforming_strings: %v", err)
			}
			if setting != "off" {
				t.Fatalf("off-mode pool standard_conforming_strings = %q, want off", setting)
			}

			ins := fmt.Sprintf(`INSERT INTO %s (%s, v) VALUES (1, 'a')`, tableIdent, colIdent)
			upd := fmt.Sprintf(`UPDATE %s SET v = 'b' WHERE %s = 1`, tableIdent, colIdent)
			del := fmt.Sprintf(`DELETE FROM %s WHERE %s = 1`, tableIdent, colIdent)
			for _, q := range []string{ins, upd, del} {
				if _, err := offPool.Exec(ctx, q); err != nil {
					t.Fatalf("off-mode capture write %q: %v", q, err)
				}
			}

			rows, err := base.Query(ctx, `
				SELECT op, table_name, pk->>$1
				  FROM public.hs_outbox
				 WHERE table_name = $2
				 ORDER BY seq`, colName, "public."+tableName)
			if err != nil {
				t.Fatalf("read outbox: %v", err)
			}
			defer rows.Close()
			var got []string
			for rows.Next() {
				var op, tableNameGot, pk string
				if err := rows.Scan(&op, &tableNameGot, &pk); err != nil {
					t.Fatalf("scan outbox: %v", err)
				}
				got = append(got, strings.TrimSpace(op)+"|"+tableNameGot+"|"+pk)
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("rows outbox: %v", err)
			}
			want := []string{
				"I|public." + tableName + "|1",
				"U|public." + tableName + "|1",
				"D|public." + tableName + "|1",
			}
			if strings.Join(got, ",") != strings.Join(want, ",") {
				t.Fatalf("outbox rows = %v, want %v", got, want)
			}
		})
	}
}
