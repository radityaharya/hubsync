//go:build integration

package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/db"
	"hubsync/internal/testutil"
)

func setupConflictDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	lwwPurgeExec(t, pool, `CREATE TABLE public.customer (
		customer_id text PRIMARY KEY,
		name text NOT NULL,
		updated_at timestamptz NOT NULL,
		updated_by text NOT NULL,
		deleted_at timestamptz
	)`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('shared')`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.customer', 'shared', 'row', ARRAY['customer_id'])`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww)
		VALUES ('public.customer', 'store', 'hub', true),
		       ('public.customer', 'store', 'store', true),
		       ('public.customer', 'hub', 'store', true)`)
	if err := admin.NewCaptureInstaller(pool).Install(ctx, "public.customer"); err != nil {
		t.Fatalf("install capture: %v", err)
	}
	return pool
}

func seedConflict(t *testing.T, pool *pgxpool.Pool, decision, incomingName string) int64 {
	t.Helper()
	local := `{"customer_id":"c1","name":"local","note":"n","updated_at":"2026-06-02T00:00:00Z","updated_by":"hub","deleted_at":null}`
	incoming := `{"customer_id":"c1","name":"` + incomingName + `","note":"n","updated_at":"2026-06-01T00:00:00Z","updated_by":"store1","deleted_at":null}`
	var id int64
	err := pool.QueryRow(context.Background(), `
		INSERT INTO hs_conflict_log (table_name, pk, origin, decision, local_row, incoming)
		VALUES ('public.customer', '{"customer_id":"c1"}'::jsonb, 'store1', $1, $2::jsonb, $3::jsonb)
		RETURNING id`, decision, local, incoming).Scan(&id)
	if err != nil {
		t.Fatalf("insert conflict: %v", err)
	}
	return id
}

func TestConflicts_ListShowAndAccept(t *testing.T) {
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
	other := seedConflict(t, pool, "incoming_won", "won")

	rows, err := admin.ListConflicts(ctx, pool, 10)
	if err != nil {
		t.Fatalf("ListConflicts: %v", err)
	}
	if len(rows) != 2 || rows[0].ID != other || rows[1].ID != id {
		t.Fatalf("ListConflicts = %+v, want newest first ids %d,%d", rows, other, id)
	}
	one, err := admin.GetConflict(ctx, pool, id)
	if err != nil {
		t.Fatalf("GetConflict: %v", err)
	}
	if one.TableName != "public.customer" || one.Origin != "store1" || one.Decision != "local_won" ||
		one.Resolution != nil || string(one.PK) != `{"customer_id": "c1"}` && string(one.PK) != `{"customer_id":"c1"}` {
		t.Fatalf("GetConflict = %+v", one)
	}
	if _, err := admin.GetConflict(ctx, pool, 999999); !errors.Is(err, admin.ErrConflictNotFound) {
		t.Fatalf("missing conflict err = %v, want ErrConflictNotFound", err)
	}
	if err := admin.AcceptConflict(ctx, pool, other, "alice", &clock.Fake{T: time.Date(2026, 6, 3, 0, 0, 0, 0, time.UTC)}); !errors.Is(err, admin.ErrConflictNotLoser) {
		t.Fatalf("accept incoming_won err = %v, want ErrConflictNotLoser", err)
	}

	fixed := time.Date(2026, 6, 3, 12, 0, 0, 0, time.UTC)
	if err := admin.AcceptConflict(ctx, pool, id, "alice", &clock.Fake{T: fixed}); err != nil {
		t.Fatalf("AcceptConflict: %v", err)
	}
	var name, updatedBy string
	var updatedAt time.Time
	if err := pool.QueryRow(ctx, `SELECT name, updated_by, updated_at FROM public.customer WHERE customer_id = 'c1'`).
		Scan(&name, &updatedBy, &updatedAt); err != nil {
		t.Fatalf("read accepted row: %v", err)
	}
	wantFresh := fixed.Add(time.Microsecond)
	if name != "incoming" || updatedBy != "hub" || !updatedAt.Equal(wantFresh) {
		t.Fatalf("accepted row = (%q, %q, %v), want (incoming, hub, %v)", name, updatedBy, updatedAt, wantFresh)
	}

	var outboxCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_outbox WHERE table_name = 'public.customer'`).Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if outboxCount != 1 {
		t.Fatalf("outbox rows after accept = %d, want exactly 1 (manual emit, no capture duplicate)", outboxCount)
	}
	var txnBytes, rowBytes int64
	if err := pool.QueryRow(ctx, `SELECT t.byte_count, pg_column_size(o.row_data)
		  FROM hs_txn t
		  JOIN hs_outbox o ON o.day = t.day AND o.txid = t.txid AND o.channel = t.channel
		 WHERE t.channel = 'shared' AND t.commit_no IS NOT NULL
		 ORDER BY t.commit_no DESC
		 LIMIT 1`).Scan(&txnBytes, &rowBytes); err != nil {
		t.Fatalf("read accepted byte_count: %v", err)
	}
	if txnBytes <= 0 || rowBytes <= 0 || txnBytes < rowBytes/2 || txnBytes > rowBytes*2 {
		t.Fatalf("accepted byte_count = %d, outbox row bytes = %d (want >0 within 2x)", txnBytes, rowBytes)
	}
	var origin, op string
	var rowData string
	if err := pool.QueryRow(ctx, `SELECT origin, op, row_data::text FROM hs_outbox
		WHERE table_name = 'public.customer'`).Scan(&origin, &op, &rowData); err != nil {
		t.Fatalf("read outbox: %v", err)
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(rowData), &obj); err != nil {
		t.Fatalf("decode outbox row_data: %v", err)
	}
	if origin != "hub" || op != "U" || obj["name"] != "incoming" || obj["updated_by"] != "hub" {
		t.Fatalf("outbox row = origin=%q op=%q row=%s", origin, op, rowData)
	}

	after, err := admin.GetConflict(ctx, pool, id)
	if err != nil {
		t.Fatalf("GetConflict after accept: %v", err)
	}
	if after.Resolution == nil || *after.Resolution != "accepted" || after.ResolvedBy == nil ||
		*after.ResolvedBy != "alice" || after.ResolvedAt == nil || !after.ResolvedAt.Equal(fixed) {
		t.Fatalf("conflict resolution = %+v", after)
	}
	if err := admin.AcceptConflict(ctx, pool, id, "bob", &clock.Fake{T: fixed}); !errors.Is(err, admin.ErrConflictAlreadyResolved) {
		t.Fatalf("second accept err = %v, want ErrConflictAlreadyResolved", err)
	}
	if err := admin.AcceptConflict(ctx, pool, 999999, "bob", &clock.Fake{T: fixed}); !errors.Is(err, admin.ErrConflictNotFound) {
		t.Fatalf("accept missing err = %v, want ErrConflictNotFound", err)
	}
}

func insertDeadLetterRow(t *testing.T, pool *pgxpool.Pool, batchID uuid.UUID, commitNo int64, rows string) int64 {
	t.Helper()
	var id int64
	err := pool.QueryRow(context.Background(), `
		INSERT INTO hs_dead_letter (batch_id, commit_no, error, rows)
		VALUES ($1, $2, 'apply: apply_failed', $3::jsonb)
		RETURNING id`, batchID, commitNo, rows).Scan(&id)
	if err != nil {
		t.Fatalf("insert dead letter: %v", err)
	}
	return id
}

func TestDeadletter_ReplayAndDiscard(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	lwwPurgeExec(t, pool, `CREATE SCHEMA app`)
	lwwPurgeExec(t, pool, `CREATE TABLE app.items (id int PRIMARY KEY, name text NOT NULL)`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES
		('hub', 'hub', 'active'), ('store1', 'store', 'active')`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('trading')`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('app.items', 'trading', 'row', ARRAY['id'])`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group)
		VALUES ('app.items', 'store', 'hub'), ('app.items', 'store', 'store')`)
	oldBatch := uuid.New()
	lwwPurgeExec(t, pool, `INSERT INTO hs_applied_batch (peer, batch_id)
		VALUES ('store1', $1)`, oldBatch)

	validRows := `[{"c":7,"seq":1,"origin":"store1","t":"app.items","op":"I","pk":{"id":1},"row":{"id":1,"name":"replayed"}}]`
	id := insertDeadLetterRow(t, pool, oldBatch, 7, validRows)

	fixed := time.Date(2026, 6, 3, 12, 0, 0, 0, time.UTC)
	if err := admin.ReplayDeadLetter(ctx, pool, id, "bob", &clock.Fake{T: fixed}); err != nil {
		t.Fatalf("ReplayDeadLetter: %v", err)
	}
	var name string
	if err := pool.QueryRow(ctx, `SELECT name FROM app.items WHERE id = 1`).Scan(&name); err != nil {
		t.Fatalf("read replayed row: %v", err)
	}
	if name != "replayed" {
		t.Fatalf("replayed row name = %q, want replayed", name)
	}
	// Replay used a fresh batch id, not oldBatch.
	var oldApplied, newApplied int
	if err := pool.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM hs_applied_batch WHERE peer = 'store1' AND batch_id = $1),
		(SELECT count(*) FROM hs_applied_batch WHERE peer = 'store1' AND batch_id <> $1)`, oldBatch).Scan(&oldApplied, &newApplied); err != nil {
		t.Fatalf("read applied batches: %v", err)
	}
	if oldApplied != 1 || newApplied != 1 {
		t.Fatalf("applied batches old=%d new=%d, want 1/1", oldApplied, newApplied)
	}
	// Replay on the hub relays store->store rows with their original origin.
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.items' AND origin = 'store1' AND op = 'I'`); got != 1 {
		t.Fatalf("relayed outbox rows after replay = %d, want 1", got)
	}
	dl, err := admin.Get(ctx, pool, id)
	if err != nil {
		t.Fatalf("Get after replay: %v", err)
	}
	if dl.Status != admin.DeadLetterReplayed || dl.ResolvedBy == nil || *dl.ResolvedBy != "bob" ||
		dl.ResolvedAt == nil || !dl.ResolvedAt.Equal(fixed) {
		t.Fatalf("dead letter after replay = %+v", dl)
	}
	if err := admin.ReplayDeadLetter(ctx, pool, id, "bob", &clock.Fake{T: fixed}); !errors.Is(err, admin.ErrDeadLetterResolved) {
		t.Fatalf("second replay err = %v, want ErrDeadLetterResolved", err)
	}

	// Discard records who did it.
	discardID := insertDeadLetterRow(t, pool, oldBatch, 8,
		`[{"c":8,"seq":1,"origin":"store1","t":"app.items","op":"I","pk":{"id":2},"row":{"id":2,"name":"discard"}}]`)
	if err := admin.DiscardDeadLetter(ctx, pool, discardID, "carol", &clock.Fake{T: fixed}); err != nil {
		t.Fatalf("DiscardDeadLetter: %v", err)
	}
	dl, err = admin.Get(ctx, pool, discardID)
	if err != nil {
		t.Fatalf("Get after discard: %v", err)
	}
	if dl.Status != admin.DeadLetterDiscarded || dl.ResolvedBy == nil || *dl.ResolvedBy != "carol" {
		t.Fatalf("discarded dead letter = %+v", dl)
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM app.items WHERE id = 2`); got != 0 {
		t.Fatalf("discarded row was applied")
	}
	if err := admin.DiscardDeadLetter(ctx, pool, discardID, "carol", &clock.Fake{T: fixed}); !errors.Is(err, admin.ErrDeadLetterResolved) {
		t.Fatalf("second discard err = %v, want ErrDeadLetterResolved", err)
	}
	if err := admin.DiscardDeadLetter(ctx, pool, 999999, "carol", &clock.Fake{T: fixed}); !errors.Is(err, admin.ErrDeadLetterNotFound) {
		t.Fatalf("discard missing err = %v, want ErrDeadLetterNotFound", err)
	}

	// A replay that still fails leaves the dead letter pending.
	badID := insertDeadLetterRow(t, pool, oldBatch, 9,
		`[{"c":9,"seq":1,"origin":"store1","t":"app.items","op":"I","pk":{"id":3},"row":{"id":3,"name":null}}]`)
	if err := admin.ReplayDeadLetter(ctx, pool, badID, "dave", &clock.Fake{T: fixed}); err == nil {
		t.Fatal("replay of still-failing transaction succeeded, want error")
	}
	dl, err = admin.Get(ctx, pool, badID)
	if err != nil {
		t.Fatalf("Get after failed replay: %v", err)
	}
	if dl.Status != admin.DeadLetterPending || dl.ResolvedBy != nil {
		t.Fatalf("failed replay changed dead letter to %+v, want pending", dl)
	}
}

// TestConflicts_AcceptKeepsScalarJSONBNull: an accepted incoming row whose
// jsonb column holds JSON null (carried by the capture fidelity marker) must
// keep JSON null, not become SQL NULL, exactly as the normal apply path does.
func TestConflicts_AcceptKeepsScalarJSONBNull(t *testing.T) {
	ctx := context.Background()
	pool := setupConflictDB(t)
	lwwPurgeExec(t, pool, `ALTER TABLE public.customer ADD COLUMN doc jsonb`)
	if err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO public.customer (customer_id, name, updated_at, updated_by, doc)
			VALUES ('c1', 'local', '2026-06-02T00:00:00Z', 'hub', '{"a":1}')`)
		return err
	}); err != nil {
		t.Fatalf("seed local row: %v", err)
	}
	var key string
	if err := pool.QueryRow(ctx, `SELECT hs_fx_key()`).Scan(&key); err != nil {
		t.Fatalf("hs_fx_key: %v", err)
	}
	keyJSON, _ := json.Marshal(key)
	incoming := `{"customer_id":"c1","name":"incoming","doc":null,"updated_at":"2026-06-01T00:00:00Z","updated_by":"store1","deleted_at":null,` +
		string(keyJSON) + `:{"doc":"null"}}`
	var id int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO hs_conflict_log (table_name, pk, origin, decision, local_row, incoming)
		VALUES ('public.customer', '{"customer_id":"c1"}'::jsonb, 'store1', 'local_won',
		        '{"customer_id":"c1","name":"local","updated_at":"2026-06-02T00:00:00Z","updated_by":"hub"}'::jsonb, $1::jsonb)
		RETURNING id`, incoming).Scan(&id); err != nil {
		t.Fatalf("insert conflict: %v", err)
	}
	if err := admin.AcceptConflict(ctx, pool, id, "alice", &clock.Fake{T: time.Date(2026, 6, 3, 0, 0, 0, 0, time.UTC)}); err != nil {
		t.Fatalf("AcceptConflict: %v", err)
	}
	var sqlNull bool
	var typ *string
	if err := pool.QueryRow(ctx, `SELECT doc IS NULL, jsonb_typeof(doc) FROM public.customer WHERE customer_id = 'c1'`).Scan(&sqlNull, &typ); err != nil {
		t.Fatalf("read doc: %v", err)
	}
	if sqlNull || typ == nil || *typ != "null" {
		t.Fatalf("accepted doc: sql NULL=%v jsonb_typeof=%v, want JSON null", sqlNull, typ)
	}
}

// TestConflicts_AcceptFreshVersionBeatsConcurrentWrite: accepting a losing
// incoming row stamps a fresh version from the current local row, so it must
// lock that row before reading it. Without FOR UPDATE, a concurrent local
// write that committed after the read is overwritten by a lower version,
// moving the row's LWW version backwards and diverging from the relayed row.
func TestConflicts_AcceptFreshVersionBeatsConcurrentWrite(t *testing.T) {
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

	concurrentAt := time.Date(2026, 6, 4, 0, 0, 0, 0, time.UTC)
	txB, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin concurrent write: %v", err)
	}
	defer func() { _ = txB.Rollback(ctx) }()
	if _, err := txB.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
		t.Fatalf("set applying on concurrent tx: %v", err)
	}
	if _, err := txB.Exec(ctx, `UPDATE public.customer
		SET name = 'concurrent', updated_at = $1, updated_by = 'hub'
		WHERE customer_id = 'c1'`, concurrentAt); err != nil {
		t.Fatalf("concurrent update: %v", err)
	}

	acceptAt := time.Date(2026, 6, 3, 0, 0, 0, 0, time.UTC)
	done := make(chan error, 1)
	go func() {
		done <- admin.AcceptConflict(ctx, pool, id, "alice", &clock.Fake{T: acceptAt})
	}()

	// Wait until AcceptConflict is blocked on txB's row lock.
	deadline := time.Now().Add(5 * time.Second)
	for {
		var waiting int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND state = 'active'
			  AND wait_event_type = 'Lock' AND pid <> pg_backend_pid()`).Scan(&waiting); err != nil {
			t.Fatalf("poll lock wait: %v", err)
		}
		if waiting > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("AcceptConflict did not block on the concurrent row lock")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := txB.Commit(ctx); err != nil {
		t.Fatalf("commit concurrent write: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("AcceptConflict: %v", err)
	}

	wantFresh := concurrentAt.Add(time.Microsecond)
	var name string
	var updatedAt time.Time
	if err := pool.QueryRow(ctx, `SELECT name, updated_at FROM public.customer WHERE customer_id = 'c1'`).
		Scan(&name, &updatedAt); err != nil {
		t.Fatalf("read accepted row: %v", err)
	}
	if name != "incoming" {
		t.Fatalf("accepted row name = %q, want incoming", name)
	}
	if !updatedAt.Equal(wantFresh) {
		t.Fatalf("accepted row updated_at = %s, want %s (must be newer than concurrent write %s)",
			updatedAt.Format(time.RFC3339Nano), wantFresh.Format(time.RFC3339Nano), concurrentAt.Format(time.RFC3339Nano))
	}
	var outboxAt time.Time
	if err := pool.QueryRow(ctx, `SELECT (row_data->>'updated_at')::timestamptz
		FROM hs_outbox WHERE table_name = 'public.customer'`).Scan(&outboxAt); err != nil {
		t.Fatalf("read accepted outbox row: %v", err)
	}
	if !outboxAt.Equal(wantFresh) {
		t.Fatalf("accepted outbox updated_at = %s, want %s", outboxAt.Format(time.RFC3339Nano), wantFresh.Format(time.RFC3339Nano))
	}
}

// TestConflicts_AcceptFreshVersionBeatsConcurrentInsert: when no local row is
// visible at the first read, a concurrent insert of the same key must not be
// overwritten by the older fresh stamp computed from the no-row read. The
// version-guarded upsert leaves it, retries against the locked row and stamps
// a version newer than the concurrent insert.
func TestConflicts_AcceptFreshVersionBeatsConcurrentInsert(t *testing.T) {
	ctx := context.Background()
	pool := setupConflictDB(t)
	id := seedConflict(t, pool, "local_won", "incoming")

	concurrentAt := time.Date(2026, 6, 4, 0, 0, 0, 0, time.UTC)
	txB, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin concurrent insert: %v", err)
	}
	defer func() { _ = txB.Rollback(ctx) }()
	if _, err := txB.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
		t.Fatalf("set applying on concurrent tx: %v", err)
	}
	if _, err := txB.Exec(ctx, `INSERT INTO public.customer
		(customer_id, name, updated_at, updated_by) VALUES ('c1', 'concurrent', $1, 'hub')`,
		concurrentAt); err != nil {
		t.Fatalf("concurrent insert: %v", err)
	}

	acceptAt := time.Date(2026, 6, 3, 0, 0, 0, 0, time.UTC)
	done := make(chan error, 1)
	go func() {
		done <- admin.AcceptConflict(ctx, pool, id, "alice", &clock.Fake{T: acceptAt})
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		var waiting int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND state = 'active'
			  AND wait_event_type = 'Lock' AND pid <> pg_backend_pid()`).Scan(&waiting); err != nil {
			t.Fatalf("poll lock wait: %v", err)
		}
		if waiting > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("AcceptConflict did not block on the concurrent insert")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := txB.Commit(ctx); err != nil {
		t.Fatalf("commit concurrent insert: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("AcceptConflict: %v", err)
	}

	wantFresh := concurrentAt.Add(time.Microsecond)
	var name string
	var updatedAt time.Time
	if err := pool.QueryRow(ctx, `SELECT name, updated_at FROM public.customer WHERE customer_id = 'c1'`).
		Scan(&name, &updatedAt); err != nil {
		t.Fatalf("read accepted row: %v", err)
	}
	if name != "incoming" || !updatedAt.Equal(wantFresh) {
		t.Fatalf("accepted row = (%q, %s), want (incoming, %s)",
			name, updatedAt.Format(time.RFC3339Nano), wantFresh.Format(time.RFC3339Nano))
	}
	var outboxOp string
	var outboxAt time.Time
	if err := pool.QueryRow(ctx, `SELECT op, (row_data->>'updated_at')::timestamptz
		FROM hs_outbox WHERE table_name = 'public.customer'`).Scan(&outboxOp, &outboxAt); err != nil {
		t.Fatalf("read accepted outbox row: %v", err)
	}
	if outboxOp != "U" || !outboxAt.Equal(wantFresh) {
		t.Fatalf("accepted outbox = (op %q, updated_at %s), want (U, %s)",
			outboxOp, outboxAt.Format(time.RFC3339Nano), wantFresh.Format(time.RFC3339Nano))
	}
}
