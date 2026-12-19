//go:build integration

package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/db"
)

func waitForLockWaiter(t *testing.T, ctx context.Context, pool *pgxpool.Pool, appQuerySubstr string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var count int
		err := pool.QueryRow(ctx, `
			SELECT count(*)
			  FROM pg_stat_activity
			 WHERE datname = current_database()
			   AND wait_event_type = 'Lock'
			   AND query LIKE '%' || $1 || '%'`, appQuerySubstr).Scan(&count)
		if err != nil {
			t.Fatalf("poll pg_stat_activity: %v", err)
		}
		if count > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for lock waiter matching %q", appQuerySubstr)
}

func TestConflicts_AcceptSerializesConcurrentUpdate(t *testing.T) {
	ctx := context.Background()
	pool := setupConflictDB(t)
	if err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO public.customer (customer_id, name, updated_at, updated_by)
			VALUES ('c1', 'local', '2026-06-02T00:00:00Z', 'hub')`)
		return err
	}); err != nil {
		t.Fatalf("seed local row: %v", err)
	}
	id := seedConflict(t, pool, "local_won", "incoming")

	concurrentAt := time.Date(2026, 6, 3, 12, 0, 5, 0, time.UTC)
	acceptClock := time.Date(2026, 6, 3, 12, 0, 0, 0, time.UTC)

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin concurrent tx: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
		t.Fatalf("set applying: %v", err)
	}
	if _, err := tx.Exec(ctx, `UPDATE public.customer SET name = 'concurrent', updated_at = $1, updated_by = 'store2' WHERE customer_id = 'c1'`, concurrentAt); err != nil {
		t.Fatalf("concurrent update: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- admin.AcceptConflict(ctx, pool, id, "alice", &clock.Fake{T: acceptClock})
	}()

	waitForLockWaiter(t, ctx, pool, "FOR UPDATE OF t")

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit concurrent tx: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("AcceptConflict: %v", err)
	}

	var name, updatedBy string
	var updatedAt time.Time
	if err := pool.QueryRow(ctx, `SELECT name, updated_by, updated_at FROM public.customer WHERE customer_id = 'c1'`).
		Scan(&name, &updatedBy, &updatedAt); err != nil {
		t.Fatalf("read row: %v", err)
	}
	wantAt := concurrentAt.Add(time.Microsecond)
	if name != "incoming" || updatedBy != "hub" || !updatedAt.Equal(wantAt) {
		t.Fatalf("accepted row = (%q, %q, %v), want (incoming, hub, %v)", name, updatedBy, updatedAt, wantAt)
	}
	var outboxOp, outboxAt string
	if err := pool.QueryRow(ctx, `SELECT op, row_data->>'updated_at' FROM hs_outbox WHERE table_name = 'public.customer'`).
		Scan(&outboxOp, &outboxAt); err != nil {
		t.Fatalf("read outbox: %v", err)
	}
	parsedOutboxAt, err := time.Parse(time.RFC3339Nano, outboxAt)
	if err != nil {
		t.Fatalf("parse outbox updated_at %q: %v", outboxAt, err)
	}
	if outboxOp != "U" || !parsedOutboxAt.Equal(wantAt) {
		t.Fatalf("outbox = (op=%q, updated_at=%q), want (U, %v)", outboxOp, outboxAt, wantAt)
	}
}

func TestConflicts_AcceptRetriesOnConcurrentInsert(t *testing.T) {
	ctx := context.Background()
	pool := setupConflictDB(t)
	id := seedConflict(t, pool, "local_won", "incoming")

	concurrentAt := time.Date(2026, 6, 3, 12, 0, 7, 0, time.UTC)
	acceptClock := time.Date(2026, 6, 3, 12, 0, 0, 0, time.UTC)

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin concurrent insert tx: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
		t.Fatalf("set applying: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO public.customer (customer_id, name, updated_at, updated_by)
		VALUES ('c1', 'concurrent-insert', $1, 'store2')`, concurrentAt); err != nil {
		t.Fatalf("concurrent insert: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- admin.AcceptConflict(ctx, pool, id, "alice", &clock.Fake{T: acceptClock})
	}()

	waitForLockWaiter(t, ctx, pool, `INSERT INTO "public"."customer" AS t`)

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit concurrent insert tx: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("AcceptConflict: %v", err)
	}

	var name, updatedBy string
	var updatedAt time.Time
	if err := pool.QueryRow(ctx, `SELECT name, updated_by, updated_at FROM public.customer WHERE customer_id = 'c1'`).
		Scan(&name, &updatedBy, &updatedAt); err != nil {
		t.Fatalf("read row: %v", err)
	}
	wantAt := concurrentAt.Add(time.Microsecond)
	if name != "incoming" || updatedBy != "hub" || !updatedAt.Equal(wantAt) {
		t.Fatalf("accepted row = (%q, %q, %v), want (incoming, hub, %v)", name, updatedBy, updatedAt, wantAt)
	}
	var outboxOp string
	if err := pool.QueryRow(ctx, `SELECT op FROM hs_outbox WHERE table_name = 'public.customer'`).Scan(&outboxOp); err != nil {
		t.Fatalf("read outbox: %v", err)
	}
	if outboxOp != "U" {
		t.Fatalf("outbox op = %q, want U after retry saw concurrent insert", outboxOp)
	}
}

func TestConflicts_AcceptReducedTimestampPrecision(t *testing.T) {
	cases := []struct {
		name      string
		precision int
		step      time.Duration
	}{
		{name: "timestamptz_3", precision: 3, step: time.Millisecond},
		{name: "timestamptz_0", precision: 0, step: time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			pool := setupConflictDB(t)
			lwwPurgeExec(t, pool, fmt.Sprintf(`ALTER TABLE public.customer ALTER COLUMN updated_at TYPE timestamptz(%d)`, tc.precision))

			base := time.Date(2026, 6, 3, 12, 0, 10, 0, time.UTC)
			if err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
				if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, `INSERT INTO public.customer (customer_id, name, updated_at, updated_by)
					VALUES ('c1', 'local', $1, 'hub')`, base)
				return err
			}); err != nil {
				t.Fatalf("seed local row: %v", err)
			}
			id := seedConflict(t, pool, "local_won", "incoming")

			// Clock is slightly ahead of base by less than one step, so +1us would truncate back to base.
			clkTime := base.Add(tc.step / 10)
			if tc.precision == 3 {
				clkTime = base.Add(100 * time.Microsecond)
			}
			if err := admin.AcceptConflict(ctx, pool, id, "alice", &clock.Fake{T: clkTime}); err != nil {
				t.Fatalf("AcceptConflict: %v", err)
			}

			var updatedAt time.Time
			if err := pool.QueryRow(ctx, `SELECT updated_at FROM public.customer WHERE customer_id = 'c1'`).Scan(&updatedAt); err != nil {
				t.Fatalf("read row: %v", err)
			}
			wantAt := base.Add(tc.step)
			if !updatedAt.Equal(wantAt) || !updatedAt.After(base) {
				t.Fatalf("updated_at = %v, want %v (strictly after %v)", updatedAt, wantAt, base)
			}
			var outboxAtStr string
			if err := pool.QueryRow(ctx, `SELECT row_data->>'updated_at' FROM hs_outbox WHERE table_name = 'public.customer'`).Scan(&outboxAtStr); err != nil {
				t.Fatalf("read outbox: %v", err)
			}
			outboxAt, err := time.Parse(time.RFC3339Nano, outboxAtStr)
			if err != nil {
				t.Fatalf("parse outbox updated_at %q: %v", outboxAtStr, err)
			}
			if !outboxAt.Equal(wantAt) {
				t.Fatalf("outbox updated_at = %v, want exact match %v", outboxAt, wantAt)
			}
		})
	}
}

func TestConflicts_AcceptDropsRemovedColumnsFromOutbox(t *testing.T) {
	ctx := context.Background()
	pool := setupConflictDB(t)
	lwwPurgeExec(t, pool, `ALTER TABLE public.customer ADD COLUMN legacy text, ADD COLUMN old_doc jsonb, ADD COLUMN doc jsonb`)
	if err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO public.customer (customer_id, name, updated_at, updated_by, legacy, old_doc, doc)
			VALUES ('c1', 'local', '2026-06-02T00:00:00Z', 'hub', 'old', 'null'::jsonb, '{"a":1}'::jsonb)`)
		return err
	}); err != nil {
		t.Fatalf("seed local row: %v", err)
	}

	var fxKey string
	if err := pool.QueryRow(ctx, `SELECT hs_fx_key()`).Scan(&fxKey); err != nil {
		t.Fatalf("hs_fx_key: %v", err)
	}
	fxKeyJSON, _ := json.Marshal(fxKey)
	incoming := `{"customer_id":"c1","name":"incoming","legacy":"v","old_doc":null,"doc":null,` +
		`"updated_at":"2026-06-01T00:00:00Z","updated_by":"store1","deleted_at":null,` +
		string(fxKeyJSON) + `:{"old_doc":"null","doc":"null"}}`
	var id int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO hs_conflict_log (table_name, pk, origin, decision, local_row, incoming)
		VALUES ('public.customer', '{"customer_id":"c1"}'::jsonb, 'store1', 'local_won',
		        '{"customer_id":"c1","name":"local","updated_at":"2026-06-02T00:00:00Z","updated_by":"hub"}'::jsonb, $1::jsonb)
		RETURNING id`, incoming).Scan(&id); err != nil {
		t.Fatalf("insert conflict: %v", err)
	}

	lwwPurgeExec(t, pool, `ALTER TABLE public.customer DROP COLUMN legacy, DROP COLUMN old_doc`)

	if err := admin.AcceptConflict(ctx, pool, id, "alice", &clock.Fake{T: time.Date(2026, 6, 3, 0, 0, 0, 0, time.UTC)}); err != nil {
		t.Fatalf("AcceptConflict: %v", err)
	}

	var sqlNull bool
	var docType *string
	if err := pool.QueryRow(ctx, `SELECT doc IS NULL, jsonb_typeof(doc) FROM public.customer WHERE customer_id = 'c1'`).Scan(&sqlNull, &docType); err != nil {
		t.Fatalf("read doc: %v", err)
	}
	if sqlNull || docType == nil || *docType != "null" {
		t.Fatalf("local doc sqlNull=%v type=%v, want JSON null", sqlNull, docType)
	}

	var rowData string
	if err := pool.QueryRow(ctx, `SELECT row_data::text FROM hs_outbox WHERE table_name = 'public.customer'`).Scan(&rowData); err != nil {
		t.Fatalf("read outbox row_data: %v", err)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(rowData), &obj); err != nil {
		t.Fatalf("decode outbox row_data: %v", err)
	}
	for _, dropped := range []string{"legacy", "old_doc"} {
		if _, ok := obj[dropped]; ok {
			t.Fatalf("dropped column %q leaked into outbox row_data: %s", dropped, rowData)
		}
	}
	rawMarker, ok := obj[fxKey]
	if !ok {
		t.Fatalf("fidelity marker %q missing from outbox row_data: %s", fxKey, rowData)
	}
	var marker map[string]string
	if err := json.Unmarshal(rawMarker, &marker); err != nil {
		t.Fatalf("decode outbox marker: %v", err)
	}
	if len(marker) != 1 || marker["doc"] != "null" {
		t.Fatalf("outbox fidelity marker = %+v, want {doc:null}", marker)
	}
}

func TestConflicts_AcceptBoundedRetryError(t *testing.T) {
	for _, tc := range []struct {
		name    string
		seedRow bool
		trigger string
	}{
		{name: "insert_path", seedRow: false, trigger: "BEFORE INSERT"},
		{name: "update_path", seedRow: true, trigger: "BEFORE UPDATE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			pool := setupConflictDB(t)
			if tc.seedRow {
				if err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
					if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
						return err
					}
					_, err := tx.Exec(ctx, `INSERT INTO public.customer (customer_id, name, updated_at, updated_by)
						VALUES ('c1', 'local', '2026-06-02T00:00:00Z', 'hub')`)
					return err
				}); err != nil {
					t.Fatalf("seed local row: %v", err)
				}
			}
			id := seedConflict(t, pool, "local_won", "incoming")

			lwwPurgeExec(t, pool, `CREATE SEQUENCE public.accept_attempt_seq`)
			lwwPurgeExec(t, pool, `
				CREATE FUNCTION public.skip_accept_write() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN
					PERFORM nextval('public.accept_attempt_seq');
					RETURN NULL;
				END $$`)
			lwwPurgeExec(t, pool, fmt.Sprintf(`
				CREATE TRIGGER aaa_skip_accept_write %s ON public.customer
				FOR EACH ROW EXECUTE FUNCTION public.skip_accept_write()`, tc.trigger))

			err := admin.AcceptConflict(ctx, pool, id, "alice", &clock.Fake{T: time.Date(2026, 6, 3, 0, 0, 0, 0, time.UTC)})
			if !errors.Is(err, admin.ErrConflictAcceptRace) {
				t.Fatalf("AcceptConflict err = %v, want ErrConflictAcceptRace", err)
			}

			var attempts int64
			if err := pool.QueryRow(ctx, `SELECT last_value FROM public.accept_attempt_seq`).Scan(&attempts); err != nil {
				t.Fatalf("read attempt sequence: %v", err)
			}
			if attempts != 3 {
				t.Fatalf("retry attempts = %d, want 3", attempts)
			}
			if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'public.customer'`); got != 0 {
				t.Fatalf("outbox rows after failed accept = %d, want 0", got)
			}
			after, err := admin.GetConflict(ctx, pool, id)
			if err != nil {
				t.Fatalf("GetConflict: %v", err)
			}
			if after.Resolution != nil {
				t.Fatalf("conflict resolution after failed accept = %v, want nil", *after.Resolution)
			}
		})
	}
}

func TestConflicts_AcceptRefusesNonApplyingRole(t *testing.T) {
	ctx := context.Background()
	pool := setupConflictDB(t)
	id := seedConflict(t, pool, "local_won", "incoming")
	lwwPurgeExec(t, pool, `INSERT INTO hs_meta (key, value) VALUES ('applying_role', 'other_role')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)

	clk := &clock.Fake{T: time.Date(2026, 6, 3, 0, 0, 0, 0, time.UTC)}
	err := admin.AcceptConflict(ctx, pool, id, "alice", clk)
	if !errors.Is(err, admin.ErrNotApplyingRole) {
		t.Fatalf("AcceptConflict err = %v, want ErrNotApplyingRole", err)
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM public.customer`); got != 0 {
		t.Fatalf("customer rows after refused accept = %d, want 0", got)
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'public.customer'`); got != 0 {
		t.Fatalf("outbox rows after refused accept = %d, want 0", got)
	}
	after, err := admin.GetConflict(ctx, pool, id)
	if err != nil {
		t.Fatalf("GetConflict: %v", err)
	}
	if after.Resolution != nil {
		t.Fatalf("conflict resolution after refused accept = %v, want nil", *after.Resolution)
	}

	// Old-install fallback (missing hs_meta.applying_role) remains allowed.
	lwwPurgeExec(t, pool, `DELETE FROM hs_meta WHERE key = 'applying_role'`)
	if err := admin.AcceptConflict(ctx, pool, id, "alice", clk); err != nil {
		t.Fatalf("AcceptConflict without applying_role: %v", err)
	}
}
