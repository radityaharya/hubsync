//go:build integration

package capture_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/capture"
	"hubsync/internal/db"
	"hubsync/internal/testutil"
)

func touchExec(t *testing.T, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func touchCreateLWWTables(t *testing.T, pool *pgxpool.Pool, names ...string) {
	t.Helper()
	for _, name := range names {
		touchExec(t, pool, `CREATE TABLE public.`+name+` (
			id         int PRIMARY KEY,
			name       text NOT NULL,
			updated_at timestamptz NOT NULL,
			updated_by text NOT NULL,
			deleted_at timestamptz
		)`)
	}
}

func touchTriggerCount(t *testing.T, pool *pgxpool.Pool, table string) int {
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

func TestLWW_TouchSetsUpdatedAtAndBy(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()
	touchCreateLWWTables(t, pool, "lww_items")

	if err := capture.InstallTouch(ctx, pool, "public.lww_items"); err != nil {
		t.Fatalf("InstallTouch: %v", err)
	}

	before := time.Now().Add(-time.Minute)
	touchExec(t, pool,
		`INSERT INTO public.lww_items (id, name, updated_at, updated_by)
		 VALUES (1, 'a', '2000-01-01T00:00:00Z', 'caller')`)
	var insAt time.Time
	var insBy string
	if err := pool.QueryRow(ctx,
		`SELECT updated_at, updated_by FROM public.lww_items WHERE id = 1`).Scan(&insAt, &insBy); err != nil {
		t.Fatalf("read inserted row: %v", err)
	}
	if insBy != "store-017" {
		t.Errorf("insert updated_by = %q, want store-017", insBy)
	}
	if !insAt.After(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("insert updated_at = %v, want clock_timestamp after 2000-01-01", insAt)
	}
	if insAt.Before(before) {
		t.Errorf("insert updated_at = %v, want current time (before=%v)", insAt, before)
	}

	time.Sleep(5 * time.Millisecond)
	touchExec(t, pool,
		`UPDATE public.lww_items
		    SET name = 'b', updated_at = '2000-01-01T00:00:00Z', updated_by = 'caller'
		  WHERE id = 1`)
	var updAt time.Time
	var updBy string
	if err := pool.QueryRow(ctx,
		`SELECT updated_at, updated_by FROM public.lww_items WHERE id = 1`).Scan(&updAt, &updBy); err != nil {
		t.Fatalf("read updated row: %v", err)
	}
	if updBy != "store-017" {
		t.Errorf("update updated_by = %q, want store-017", updBy)
	}
	if !updAt.After(insAt) {
		t.Errorf("update updated_at = %v, want after insert updated_at %v", updAt, insAt)
	}
}

func TestLWW_TouchSkippedWhileApplying(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()
	touchCreateLWWTables(t, pool, "lww_items")

	if err := capture.InstallTouch(ctx, pool, "public.lww_items"); err != nil {
		t.Fatalf("InstallTouch: %v", err)
	}

	wantAt := time.Date(2001, 2, 3, 4, 5, 6, 0, time.UTC)
	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO public.lww_items (id, name, updated_at, updated_by)
			 VALUES (1, 'a', $1, 'incoming-insert')`, wantAt); err != nil {
			return err
		}
		var gotAt time.Time
		var gotBy string
		if err := tx.QueryRow(ctx,
			`SELECT updated_at, updated_by FROM public.lww_items WHERE id = 1`).Scan(&gotAt, &gotBy); err != nil {
			return err
		}
		if !gotAt.Equal(wantAt) || gotBy != "incoming-insert" {
			t.Errorf("insert while applying = (%v, %q), want (%v, incoming-insert)", gotAt, gotBy, wantAt)
		}
		if _, err := tx.Exec(ctx,
			`UPDATE public.lww_items
			    SET name = 'b', updated_at = '2002-03-04T05:06:07Z', updated_by = 'incoming-update'
			  WHERE id = 1`); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx,
			`SELECT updated_at, updated_by FROM public.lww_items WHERE id = 1`).Scan(&gotAt, &gotBy); err != nil {
			return err
		}
		wantUpdAt := time.Date(2002, 3, 4, 5, 6, 7, 0, time.UTC)
		if !gotAt.Equal(wantUpdAt) || gotBy != "incoming-update" {
			t.Errorf("update while applying = (%v, %q), want (%v, incoming-update)", gotAt, gotBy, wantUpdAt)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("InTx applying inserts: %v", err)
	}
}

func TestLWW_HardDeleteBlocked(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()
	touchCreateLWWTables(t, pool, "lww_items")
	touchExec(t, pool, `CREATE TABLE public.plain_items (id int PRIMARY KEY, name text)`)

	if err := capture.InstallTouch(ctx, pool, "public.lww_items"); err != nil {
		t.Fatalf("InstallTouch: %v", err)
	}
	touchExec(t, pool, `INSERT INTO public.lww_items (id, name) VALUES (1, 'a')`)
	touchExec(t, pool, `INSERT INTO public.plain_items (id, name) VALUES (1, 'a')`)

	t.Run("blocked outside applying", func(t *testing.T) {
		_, err := pool.Exec(ctx, `DELETE FROM public.lww_items WHERE id = 1`)
		if err == nil {
			t.Fatal("DELETE on LWW table succeeded, want error")
		}
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) {
			t.Fatalf("DELETE error = %v, want *pgconn.PgError", err)
		}
		if pgErr.Code != "P0001" {
			t.Errorf("SQLSTATE = %q, want P0001", pgErr.Code)
		}
		wantMsg := "hubsync: hard DELETE on last-write-wins table lww_items; use soft delete (deleted_at)"
		if !strings.Contains(pgErr.Message, wantMsg) {
			t.Errorf("message = %q, want it to contain %q", pgErr.Message, wantMsg)
		}
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM public.lww_items`).Scan(&n); err != nil {
			t.Fatalf("count rows: %v", err)
		}
		if n != 1 {
			t.Errorf("rows after blocked delete = %d, want 1", n)
		}
	})

	t.Run("allowed while applying", func(t *testing.T) {
		err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, `DELETE FROM public.lww_items WHERE id = 1`)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				t.Errorf("rows deleted while applying = %d, want 1", tag.RowsAffected())
			}
			return nil
		})
		if err != nil {
			t.Fatalf("DELETE while applying: %v", err)
		}
	})

	t.Run("allowed on non-lww table", func(t *testing.T) {
		touchExec(t, pool, `DELETE FROM public.plain_items WHERE id = 1`)
	})
}

func TestLWW_CaptureRowHasTouchedValues(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()
	touchCreateLWWTables(t, pool, "lww_items")
	touchExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('shared')`)
	touchExec(t, pool,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		 VALUES ('public.lww_items', 'shared', 'row', ARRAY['id'])`)
	touchExec(t, pool,
		`INSERT INTO hs_route (table_name, from_group, to_group, lww)
		 VALUES ('public.lww_items', 'store', 'hub', true)`)

	inst := admin.NewCaptureInstaller(pool)
	if err := inst.Install(ctx, "public.lww_items"); err != nil {
		t.Fatalf("admin Install: %v", err)
	}

	touchExec(t, pool,
		`INSERT INTO public.lww_items (id, name, updated_at, updated_by)
		 VALUES (1, 'a', '2000-01-01T00:00:00Z', 'caller')`)
	time.Sleep(5 * time.Millisecond)
	touchExec(t, pool, `UPDATE public.lww_items SET name = 'b' WHERE id = 1`)

	var tableAt time.Time
	var tableBy string
	if err := pool.QueryRow(ctx,
		`SELECT updated_at, updated_by FROM public.lww_items WHERE id = 1`).Scan(&tableAt, &tableBy); err != nil {
		t.Fatalf("read table row: %v", err)
	}

	rows, err := pool.Query(ctx, `
		SELECT op::text, row_data->>'updated_by', (row_data->>'updated_at')::timestamptz
		  FROM hs_outbox
		 WHERE table_name = 'public.lww_items'
		 ORDER BY seq`)
	if err != nil {
		t.Fatalf("query hs_outbox: %v", err)
	}
	defer rows.Close()
	type captured struct {
		op string
		by string
		at time.Time
	}
	var got []captured
	for rows.Next() {
		var c captured
		if err := rows.Scan(&c.op, &c.by, &c.at); err != nil {
			t.Fatalf("scan hs_outbox: %v", err)
		}
		got = append(got, c)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read hs_outbox: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("hs_outbox rows = %d, want 2 (I and U): %+v", len(got), got)
	}
	if got[0].op != "I" || got[1].op != "U" {
		t.Errorf("ops = %q,%q, want I,U", got[0].op, got[1].op)
	}
	for i, c := range got {
		if c.by != "store-017" {
			t.Errorf("outbox[%d] updated_by = %q, want store-017", i, c.by)
		}
		if i == 0 && c.by == "caller" {
			t.Errorf("outbox[%d] row_data kept caller updated_by", i)
		}
	}
	if got[1].by != tableBy || !got[1].at.Equal(tableAt) {
		t.Errorf("update outbox row_data = (%q, %v), want touched (%q, %v)",
			got[1].by, got[1].at, tableBy, tableAt)
	}
}

func TestLWW_InstallRejectsMissingColumns(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()

	tests := []struct {
		name     string
		create   string
		contains []string
	}{
		{
			name: "missing updated_at",
			create: `CREATE TABLE public.missing_updated_at (
				id int PRIMARY KEY, updated_by text NOT NULL, deleted_at timestamptz)`,
			contains: []string{"updated_at"},
		},
		{
			name: "missing updated_by",
			create: `CREATE TABLE public.missing_updated_by (
				id int PRIMARY KEY, updated_at timestamptz NOT NULL, deleted_at timestamptz)`,
			contains: []string{"updated_by"},
		},
		{
			name: "missing deleted_at",
			create: `CREATE TABLE public.missing_deleted_at (
				id int PRIMARY KEY, updated_at timestamptz NOT NULL, updated_by text NOT NULL)`,
			contains: []string{"deleted_at"},
		},
		{
			name: "updated_at nullable",
			create: `CREATE TABLE public.nullable_updated_at (
				id int PRIMARY KEY, updated_at timestamptz, updated_by text NOT NULL, deleted_at timestamptz)`,
			contains: []string{"updated_at", "NOT NULL"},
		},
		{
			name: "updated_by nullable",
			create: `CREATE TABLE public.nullable_updated_by (
				id int PRIMARY KEY, updated_at timestamptz NOT NULL, updated_by text, deleted_at timestamptz)`,
			contains: []string{"updated_by", "NOT NULL"},
		},
		{
			name: "updated_at wrong type",
			create: `CREATE TABLE public.wrong_updated_at (
				id int PRIMARY KEY, updated_at text NOT NULL, updated_by text NOT NULL, deleted_at timestamptz)`,
			contains: []string{"updated_at", "timestamptz"},
		},
		{
			name: "updated_by wrong type",
			create: `CREATE TABLE public.wrong_updated_by (
				id int PRIMARY KEY, updated_at timestamptz NOT NULL, updated_by int NOT NULL, deleted_at timestamptz)`,
			contains: []string{"updated_by", "text"},
		},
		{
			name: "deleted_at wrong type",
			create: `CREATE TABLE public.wrong_deleted_at (
				id int PRIMARY KEY, updated_at timestamptz NOT NULL, updated_by text NOT NULL, deleted_at date)`,
			contains: []string{"deleted_at", "timestamptz"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			touchExec(t, pool, tc.create)
			// Extract the table name from the CREATE TABLE statement.
			fields := strings.Fields(tc.create)
			var qualified string
			for i, f := range fields {
				if f == "TABLE" && i+1 < len(fields) {
					qualified = fields[i+1]
					break
				}
			}
			err := capture.InstallTouch(ctx, pool, qualified)
			if err == nil {
				t.Fatalf("InstallTouch(%s) = nil, want error", qualified)
			}
			for _, sub := range tc.contains {
				if !strings.Contains(err.Error(), sub) {
					t.Errorf("error %q does not contain %q", err.Error(), sub)
				}
			}
			name := strings.TrimPrefix(qualified, "public.")
			if n := touchTriggerCount(t, pool, name); n != 0 {
				t.Errorf("touch triggers on rejected table = %d, want 0", n)
			}
		})
	}
}

func TestLWW_InstallIdempotentAndRemove(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()
	touchCreateLWWTables(t, pool, "lww_items")

	for i := 0; i < 2; i++ {
		if err := capture.InstallTouch(ctx, pool, "public.lww_items"); err != nil {
			t.Fatalf("InstallTouch run %d: %v", i+1, err)
		}
	}
	if n := touchTriggerCount(t, pool, "lww_items"); n != 2 {
		t.Fatalf("touch triggers after two installs = %d, want 2", n)
	}
	drifts, err := capture.VerifyTouch(ctx, pool, "public.lww_items")
	if err != nil {
		t.Fatalf("VerifyTouch: %v", err)
	}
	if len(drifts) != 0 {
		t.Fatalf("VerifyTouch after install = %+v, want none", drifts)
	}

	if err := capture.RemoveTouch(ctx, pool, "public.lww_items"); err != nil {
		t.Fatalf("RemoveTouch: %v", err)
	}
	if n := touchTriggerCount(t, pool, "lww_items"); n != 0 {
		t.Fatalf("touch triggers after remove = %d, want 0", n)
	}
	if err := capture.RemoveTouch(ctx, pool, "public.lww_items"); err != nil {
		t.Fatalf("RemoveTouch second run: %v", err)
	}
	drifts, err = capture.VerifyTouch(ctx, pool, "public.lww_items")
	if err != nil {
		t.Fatalf("VerifyTouch after remove: %v", err)
	}
	if len(drifts) != 2 {
		t.Fatalf("VerifyTouch after remove = %+v, want 2 missing drifts", drifts)
	}
	for _, d := range drifts {
		if d.Kind != "missing_trigger" {
			t.Errorf("drift kind = %q, want missing_trigger", d.Kind)
		}
	}
}

func TestLWW_VerifyDetectsDroppedTrigger(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()
	touchCreateLWWTables(t, pool, "lww_items")

	install := func(t *testing.T) {
		t.Helper()
		if err := capture.InstallTouch(ctx, pool, "public.lww_items"); err != nil {
			t.Fatalf("InstallTouch: %v", err)
		}
	}

	t.Run("missing hs_touch", func(t *testing.T) {
		install(t)
		touchExec(t, pool, `DROP TRIGGER hs_touch ON public.lww_items`)
		drifts, err := capture.VerifyTouch(ctx, pool, "public.lww_items")
		if err != nil {
			t.Fatalf("VerifyTouch: %v", err)
		}
		assertTouchDrift(t, drifts, "hs_touch", "missing_trigger")
	})

	t.Run("missing hs_lww_nodelete", func(t *testing.T) {
		install(t)
		touchExec(t, pool, `DROP TRIGGER hs_lww_nodelete ON public.lww_items`)
		drifts, err := capture.VerifyTouch(ctx, pool, "public.lww_items")
		if err != nil {
			t.Fatalf("VerifyTouch: %v", err)
		}
		assertTouchDrift(t, drifts, "hs_lww_nodelete", "missing_trigger")
	})

	t.Run("disabled hs_touch", func(t *testing.T) {
		install(t)
		touchExec(t, pool, `ALTER TABLE public.lww_items DISABLE TRIGGER hs_touch`)
		drifts, err := capture.VerifyTouch(ctx, pool, "public.lww_items")
		if err != nil {
			t.Fatalf("VerifyTouch: %v", err)
		}
		assertTouchDrift(t, drifts, "hs_touch", "trigger_disabled")
	})

	t.Run("disabled hs_lww_nodelete", func(t *testing.T) {
		install(t)
		touchExec(t, pool, `ALTER TABLE public.lww_items DISABLE TRIGGER hs_lww_nodelete`)
		drifts, err := capture.VerifyTouch(ctx, pool, "public.lww_items")
		if err != nil {
			t.Fatalf("VerifyTouch: %v", err)
		}
		assertTouchDrift(t, drifts, "hs_lww_nodelete", "trigger_disabled")
	})

	t.Run("origin-only hs_touch", func(t *testing.T) {
		install(t)
		touchExec(t, pool, `ALTER TABLE public.lww_items ENABLE TRIGGER hs_touch`)
		drifts, err := capture.VerifyTouch(ctx, pool, "public.lww_items")
		if err != nil {
			t.Fatalf("VerifyTouch: %v", err)
		}
		assertTouchDrift(t, drifts, "hs_touch", "trigger_disabled")
	})

	t.Run("origin-only hs_lww_nodelete", func(t *testing.T) {
		install(t)
		touchExec(t, pool, `ALTER TABLE public.lww_items ENABLE TRIGGER hs_lww_nodelete`)
		drifts, err := capture.VerifyTouch(ctx, pool, "public.lww_items")
		if err != nil {
			t.Fatalf("VerifyTouch: %v", err)
		}
		assertTouchDrift(t, drifts, "hs_lww_nodelete", "trigger_disabled")
	})
}

func TestLWW_TouchTriggersEnabledAlways(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()
	touchCreateLWWTables(t, pool, "lww_items")
	if err := capture.InstallTouch(ctx, pool, "public.lww_items"); err != nil {
		t.Fatalf("InstallTouch: %v", err)
	}
	rows, err := pool.Query(ctx, `
		SELECT t.tgname, t.tgenabled::text
		  FROM pg_trigger t
		  JOIN pg_class c ON c.oid = t.tgrelid
		  JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE n.nspname = 'public' AND c.relname = 'lww_items'
		   AND t.tgname IN ('hs_touch', 'hs_lww_nodelete')
		 ORDER BY t.tgname`)
	if err != nil {
		t.Fatalf("query triggers: %v", err)
	}
	defer rows.Close()
	got := map[string]string{}
	for rows.Next() {
		var name, state string
		if err := rows.Scan(&name, &state); err != nil {
			t.Fatalf("scan trigger: %v", err)
		}
		got[name] = state
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	for _, name := range []string{"hs_lww_nodelete", "hs_touch"} {
		if got[name] != "A" {
			t.Errorf("%s tgenabled = %q, want A", name, got[name])
		}
	}
}

func assertTouchDrift(t *testing.T, drifts []capture.TouchDrift, trigger, kind string) {
	t.Helper()
	if len(drifts) != 1 {
		t.Fatalf("drifts = %+v, want exactly one for %s", drifts, trigger)
	}
	d := drifts[0]
	if d.Trigger != trigger || d.Kind != kind {
		t.Errorf("drift = %+v, want trigger=%s kind=%s", d, trigger, kind)
	}
	if !strings.Contains(d.Detail, trigger) {
		t.Errorf("drift detail = %q, want it to name %s", d.Detail, trigger)
	}
}

// TestLWW_TouchMonotonicLaggingClock replaces the hs_touch_clock wrapper with
// a controlled clock that lags behind the row's stored updated_at and checks
// that an UPDATE still stamps strictly after OLD.updated_at, while INSERT
// keeps using the clock value.
func TestLWW_TouchMonotonicLaggingClock(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()
	touchCreateLWWTables(t, pool, "lww_items")
	if err := capture.InstallTouch(ctx, pool, "public.lww_items"); err != nil {
		t.Fatalf("InstallTouch: %v", err)
	}

	fixed := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	setClock := func(ts time.Time) {
		t.Helper()
		touchExec(t, pool, `CREATE OR REPLACE FUNCTION hs_touch_clock() RETURNS timestamptz LANGUAGE sql VOLATILE AS $$
			SELECT '`+ts.UTC().Format(time.RFC3339Nano)+`'::timestamptz
		$$`)
	}
	setClock(fixed)
	touchExec(t, pool, `INSERT INTO public.lww_items (id, name, updated_at, updated_by)
		VALUES (1, 'a', '2000-01-01T00:00:00Z', 'caller')`)
	var insAt time.Time
	if err := pool.QueryRow(ctx, `SELECT updated_at FROM public.lww_items WHERE id = 1`).Scan(&insAt); err != nil {
		t.Fatalf("read insert updated_at: %v", err)
	}
	if !insAt.Equal(fixed) {
		t.Fatalf("insert updated_at = %v, want clock value %v", insAt, fixed)
	}

	// The controlled clock now lags 1 hour behind the stored row.
	setClock(fixed.Add(-time.Hour))
	touchExec(t, pool, `UPDATE public.lww_items SET name = 'b' WHERE id = 1`)
	var updAt time.Time
	if err := pool.QueryRow(ctx, `SELECT updated_at FROM public.lww_items WHERE id = 1`).Scan(&updAt); err != nil {
		t.Fatalf("read update updated_at: %v", err)
	}
	want := insAt.Add(time.Microsecond)
	if !updAt.Equal(want) {
		t.Fatalf("lagging update updated_at = %v, want OLD + 1us = %v", updAt, want)
	}

	// A clock ahead of the row still stamps the clock value.
	ahead := want.Add(time.Hour)
	setClock(ahead)
	touchExec(t, pool, `UPDATE public.lww_items SET name = 'c' WHERE id = 1`)
	if err := pool.QueryRow(ctx, `SELECT updated_at FROM public.lww_items WHERE id = 1`).Scan(&updAt); err != nil {
		t.Fatalf("read ahead update updated_at: %v", err)
	}
	if !updAt.Equal(ahead) {
		t.Fatalf("ahead update updated_at = %v, want clock value %v", updAt, ahead)
	}
}

func TestLWW_MigrationUpDownRoundTrip(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewDB(t)

	functionsExist := func(want bool) {
		t.Helper()
		for _, sig := range []string{"public.hs_touch()", "public.hs_block_lww_delete()"} {
			var ok bool
			if err := pool.QueryRow(ctx, `SELECT to_regprocedure($1) IS NOT NULL`, sig).Scan(&ok); err != nil {
				t.Fatalf("to_regprocedure(%s): %v", sig, err)
			}
			if ok != want {
				t.Errorf("function %s exists = %v, want %v", sig, ok, want)
			}
		}
	}

	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up: %v", err)
	}
	version, err := db.MigrationVersion(ctx, pool)
	if err != nil {
		t.Fatalf("MigrationVersion: %v", err)
	}
	if version != 17 {
		t.Errorf("migration version = %d, want 17", version)
	}
	functionsExist(true)

	// 00017 (capture search_path hardening) reverts next and keeps everything else.
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down 00017: %v", err)
	}
	version, err = db.MigrationVersion(ctx, pool)
	if err != nil {
		t.Fatalf("MigrationVersion after down 00017: %v", err)
	}
	if version != 16 {
		t.Errorf("migration version after down 00017 = %d, want 16", version)
	}
	functionsExist(true)

	// 00016 (search_path hardening) reverts next and keeps everything else.
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down 00016: %v", err)
	}
	version, err = db.MigrationVersion(ctx, pool)
	if err != nil {
		t.Fatalf("MigrationVersion after down 00016: %v", err)
	}
	if version != 15 {
		t.Errorf("migration version after down 00016 = %d, want 15", version)
	}
	functionsExist(true)

	// 00015 (watermark seed) down is a no-op and keeps the keys.
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down 00015: %v", err)
	}
	version, err = db.MigrationVersion(ctx, pool)
	if err != nil {
		t.Fatalf("MigrationVersion after down 00015: %v", err)
	}
	if version != 14 {
		t.Errorf("migration version after down 00015 = %d, want 14", version)
	}
	functionsExist(true)
	// 00014 (partition lock order) reverts next and keeps everything else.
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down 00014: %v", err)
	}
	version, err = db.MigrationVersion(ctx, pool)
	if err != nil {
		t.Fatalf("MigrationVersion after down 00014: %v", err)
	}
	if version != 13 {
		t.Errorf("migration version after down 00014 = %d, want 13", version)
	}
	functionsExist(true)

	// 00013 (delete fidelity) reverts next and keeps everything else.
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down 00013: %v", err)
	}
	functionsExist(true)

	// 00012 (byte counting) reverts next and keeps everything else.
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down 00012: %v", err)
	}
	functionsExist(true)

	// 00011 (inlined hs_applying) reverts next.
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down 00011: %v", err)
	}
	functionsExist(true)

	// 00010 (LWW hardening) reverts next and keeps the touch functions
	// (00004) in place; 00009 (capture hardening) is next.
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down 00010: %v", err)
	}
	version, err = db.MigrationVersion(ctx, pool)
	if err != nil {
		t.Fatalf("MigrationVersion after down 00010: %v", err)
	}
	if version != 9 {
		t.Errorf("migration version after down 00010 = %d, want 9", version)
	}
	functionsExist(true)

	// "down" reverts one step at a time: 9 -> 8 -> 7 -> 6 -> 5 -> 4 keep the
	// touch functions (00004), a sixth step 4 -> 3 removes them.
	for i := 0; i < 6; i++ {
		if err := db.Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("migrate down step %d: %v", i+1, err)
		}
	}
	version, err = db.MigrationVersion(ctx, pool)
	if err != nil {
		t.Fatalf("MigrationVersion after down: %v", err)
	}
	if version != 3 {
		t.Errorf("migration version after down = %d, want 3", version)
	}
	functionsExist(false)

	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up again: %v", err)
	}
	version, err = db.MigrationVersion(ctx, pool)
	if err != nil {
		t.Fatalf("MigrationVersion after re-up: %v", err)
	}
	if version != 17 {
		t.Errorf("migration version after re-up = %d, want 17", version)
	}
	functionsExist(true)
}
