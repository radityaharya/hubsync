//go:build integration

package admin_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/testutil"
)

// A jsonb primary key holding JSON null is a real key value. Decoding the pk
// with jsonb_populate_record alone produced SQL NULL, so conflict accept could
// not find the current row (recording op I instead of U) and tombstone purge
// matched no row to delete.
func TestConflicts_AcceptJSONBNullPK(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	lwwPurgeExec(t, pool, `CREATE TABLE public.cust_json (
		k jsonb PRIMARY KEY, name text NOT NULL,
		updated_at timestamptz NOT NULL, updated_by text NOT NULL, deleted_at timestamptz)`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('shared')`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.cust_json', 'shared', 'row', ARRAY['k'])`)
	lwwPurgeExec(t, pool, `INSERT INTO public.cust_json
		VALUES ('null'::jsonb, 'local', '2026-06-02T00:00:00Z', 'hub', NULL)`)

	var key string
	if err := pool.QueryRow(ctx, `SELECT hs_fx_key()`).Scan(&key); err != nil {
		t.Fatalf("hs_fx_key: %v", err)
	}
	keyJSON, _ := json.Marshal(key)
	incoming := `{"k":null,"name":"incoming","updated_at":"2026-06-01T00:00:00Z","updated_by":"store1","deleted_at":null,` +
		string(keyJSON) + `:{"k":"null"}}`
	var id int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO hs_conflict_log (table_name, pk, origin, decision, local_row, incoming)
		VALUES ('public.cust_json', '{"k":null}'::jsonb, 'store1', 'local_won',
		        '{"k":null,"name":"local","updated_at":"2026-06-02T00:00:00Z","updated_by":"hub","deleted_at":null}'::jsonb, $1::jsonb)
		RETURNING id`, incoming).Scan(&id); err != nil {
		t.Fatalf("insert conflict: %v", err)
	}
	fixed := time.Date(2026, 6, 3, 12, 0, 0, 0, time.UTC)
	if err := admin.AcceptConflict(ctx, pool, id, "alice", &clock.Fake{T: fixed}); err != nil {
		t.Fatalf("AcceptConflict: %v", err)
	}
	var name, updatedBy string
	var kNull bool
	if err := pool.QueryRow(ctx, `
		SELECT name, updated_by, k IS NULL
		  FROM public.cust_json
		 WHERE k IS NOT NULL AND jsonb_typeof(k) = 'null'`).Scan(&name, &updatedBy, &kNull); err != nil {
		t.Fatalf("read accepted row: %v", err)
	}
	if name != "incoming" || updatedBy != "hub" || kNull {
		t.Fatalf("accepted row = (name %q, updated_by %q, k is SQL NULL=%v), want incoming/hub/JSON null", name, updatedBy, kNull)
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_outbox
		WHERE table_name = 'public.cust_json' AND origin = 'hub' AND op = 'U'
		  AND jsonb_typeof(pk->'k') = 'null' AND jsonb_typeof(row_data->'k') = 'null'`); got != 1 {
		t.Fatalf("accepted outbox rows = %d, want 1 U row with JSON null key", got)
	}
}

func TestPurgeTombstones_JSONBNullPK(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	lwwPurgeExec(t, pool, `CREATE TABLE public.cust_json (
		k jsonb PRIMARY KEY, name text NOT NULL,
		updated_at timestamptz NOT NULL, updated_by text NOT NULL, deleted_at timestamptz)`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('shared')`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.cust_json', 'shared', 'row', ARRAY['k'])`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww) VALUES
		('public.cust_json', 'store', 'hub', true),
		('public.cust_json', 'store', 'store', true),
		('public.cust_json', 'hub', 'store', true)`)

	deletedAt := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	lwwPurgeExec(t, pool, `INSERT INTO public.cust_json
		VALUES ('null'::jsonb, 'x', $1, 'store1', $1)`, deletedAt)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', '1', true)`); err != nil {
		t.Fatalf("set commit_no: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.rows_shared', '1', true)`); err != nil {
		t.Fatalf("set rows: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO hs_txn (channel) VALUES ('shared')`); err != nil {
		t.Fatalf("insert hs_txn: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
		VALUES ('shared', 'store1', 'public.cust_json', 'U',
		        '{"k":null}'::jsonb,
		        '{"k":null,"name":"x","updated_at":"2026-05-01T00:00:00Z","updated_by":"store1","deleted_at":"2026-05-01T00:00:00Z"}'::jsonb)`); err != nil {
		t.Fatalf("insert hs_outbox: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed: %v", err)
	}

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	res, err := admin.PurgeTombstones(ctx, pool, admin.PurgeTombstonesOptions{
		OlderThan: 7 * 24 * time.Hour, Confirm: true, By: "alice",
		Clock: &clock.Fake{T: now},
	})
	if err != nil {
		t.Fatalf("PurgeTombstones: %v", err)
	}
	if res.Scanned != 1 || res.WouldDelete != 1 || res.Deleted != 1 {
		t.Fatalf("purge result = %+v, want scanned=1 would=1 deleted=1", res)
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM public.cust_json`); got != 0 {
		t.Fatalf("rows after purge = %d, want 0", got)
	}
}
