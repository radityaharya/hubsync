//go:build integration

package admin_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/apply"
	"hubsync/internal/clock"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

func encodeWireBatch(t *testing.T, h wire.Header, rows []wire.Row) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := wire.NewEncoder(&buf)
	if err := enc.WriteHeader(&h); err != nil {
		t.Fatalf("encode header: %v", err)
	}
	for i := range rows {
		if err := enc.WriteRow(&rows[i]); err != nil {
			t.Fatalf("encode row %d: %v", i, err)
		}
	}
	if err := enc.Flush(); err != nil {
		t.Fatalf("flush batch: %v", err)
	}
	return buf.Bytes()
}

func waitForBlockedBackend(t *testing.T, ctx context.Context, pool *pgxpool.Pool, blockingPID int32) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var blocked int
		err := pool.QueryRow(ctx, `
			SELECT count(*)
			  FROM pg_stat_activity
			 WHERE datname = current_database()
			   AND $1 = ANY(pg_blocking_pids(pid))`, blockingPID).Scan(&blocked)
		if err != nil {
			t.Fatalf("query pg_blocking_pids: %v", err)
		}
		if blocked > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for a backend to block on pid %d", blockingPID)
}

func TestDeadletter_PeerAndChannelFromAppliedBatch(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")

	lwwPurgeExec(t, pool, `CREATE SCHEMA app`)
	lwwPurgeExec(t, pool, `CREATE TABLE app.items (id int PRIMARY KEY, name text NOT NULL)`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES
		('hub', 'hub', 'active'), ('store1', 'store', 'active'), ('store2', 'store', 'active')`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('trading')`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('app.items', 'trading', 'row', ARRAY['id'])`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group)
		VALUES ('app.items', 'store', 'hub'), ('app.items', 'store', 'store')`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_meta (key, value) VALUES ('on_row_error', 'dead_letter')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)

	// Drive a real hub apply that dead-letters a failing transaction.
	// Only hs_applied_batch (never hs_batch) receives the pushed batch_id.
	batchID := uuid.New()
	payload := encodeWireBatch(t, wire.Header{
		BatchID:       batchID,
		Node:          "store1",
		Channel:       "trading",
		SchemaVersion: 1,
		FromNo:        0,
		ToNo:          1,
		TxnCount:      1,
		RowCount:      1,
	}, []wire.Row{
		{
			C:      1,
			Seq:    1,
			Origin: "store1",
			T:      "app.items",
			Op:     "I",
			PK:     []byte(`{"id":1}`),
			Row:    []byte(`{"id":1,"name":null}`), // violates NOT NULL -> dead-lettered
		},
	})

	ap, err := apply.New(apply.Options{
		Pool:          pool,
		Relay:         true,
		EnforceRoutes: true,
	})
	if err != nil {
		t.Fatalf("apply.New: %v", err)
	}
	res, err := ap.Apply(ctx, "store1", wire.NewDecoder(bytes.NewReader(payload)))
	if err != nil || res != apply.Applied {
		t.Fatalf("Apply = (%q, %v), want (applied, nil)", res, err)
	}
	if got := ap.LastDeadLettered(); got != 1 {
		t.Fatalf("LastDeadLettered = %d, want 1", got)
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_batch`); got != 0 {
		t.Fatalf("hs_batch count = %d, want 0 (receiver does not write hs_batch)", got)
	}

	list, err := admin.List(ctx, pool, 10)
	if err != nil {
		t.Fatalf("admin.List: %v", err)
	}
	if len(list) != 1 {
		t.Fatalf("admin.List len = %d, want 1", len(list))
	}
	if list[0].Peer != "store1" || list[0].Channel != "trading" {
		t.Fatalf("List peer/channel = %q/%q, want store1/trading", list[0].Peer, list[0].Channel)
	}

	got, err := admin.Get(ctx, pool, list[0].ID)
	if err != nil {
		t.Fatalf("admin.Get: %v", err)
	}
	if got.Peer != "store1" || got.Channel != "trading" {
		t.Fatalf("Get peer/channel = %q/%q, want store1/trading", got.Peer, got.Channel)
	}

	// Even if a second peer somehow recorded the same batch_id in hs_applied_batch,
	// List and Get must never duplicate the dead-letter row and must keep store1.
	lwwPurgeExec(t, pool, `INSERT INTO hs_applied_batch (peer, batch_id, applied_at)
		VALUES ('store2', $1, now() - interval '1 hour')`, batchID)
	list2, err := admin.List(ctx, pool, 10)
	if err != nil {
		t.Fatalf("admin.List with shared batch_id: %v", err)
	}
	if len(list2) != 1 {
		t.Fatalf("admin.List len = %d, want 1 (no row multiplication)", len(list2))
	}
	if list2[0].Peer != "store1" {
		t.Fatalf("List peer with shared batch_id = %q, want store1", list2[0].Peer)
	}
}

func TestDeadletter_HubReplayEnforcesRoutesOriginAndOwnerKey(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")

	lwwPurgeExec(t, pool, `CREATE SCHEMA app`)
	lwwPurgeExec(t, pool, `CREATE TABLE app.orders (
		id int NOT NULL,
		store_id text NOT NULL,
		name text NOT NULL,
		PRIMARY KEY (id, store_id)
	)`)
	lwwPurgeExec(t, pool, `CREATE TABLE app.hub_only (
		id int PRIMARY KEY,
		v text NOT NULL
	)`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_node (node_id, node_group, owner_id, status) VALUES
		('hub', 'hub', 'hub', 'active'),
		('store1', 'store', 'store1', 'active'),
		('store2', 'store', 'store2', 'active')`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('trading')`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols, owner_key) VALUES
		('app.orders', 'trading', 'row', ARRAY['id', 'store_id'], 'store_id'),
		('app.hub_only', 'trading', 'row', ARRAY['id'], NULL)`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group) VALUES
		('app.orders', 'store', 'hub'),
		('app.orders', 'store', 'store'),
		('app.hub_only', 'hub', 'store')`)

	fixed := time.Date(2026, 6, 4, 10, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: fixed}

	t.Run("forged origin rejected", func(t *testing.T) {
		b := uuid.New()
		lwwPurgeExec(t, pool, `INSERT INTO hs_applied_batch (peer, batch_id) VALUES ('store1', $1)`, b)
		id := insertDeadLetterRow(t, pool, b, 10,
			`[{"c":10,"seq":1,"origin":"store2","t":"app.orders","op":"I","pk":{"id":101,"store_id":"store1"},"row":{"id":101,"store_id":"store1","name":"forged"}}]`)

		err := admin.ReplayDeadLetterWithSkew(ctx, pool, id, "sec", clk, 0)
		if !errors.Is(err, wire.ErrBadBatch) {
			t.Fatalf("forged origin replay err = %v, want wire.ErrBadBatch", err)
		}
		if n := lwwPurgeCount(t, pool, `SELECT count(*) FROM app.orders WHERE id = 101`); n != 0 {
			t.Fatalf("forged origin row was applied (%d rows)", n)
		}
		if n := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.orders' AND pk->>'id' = '101'`); n != 0 {
			t.Fatalf("forged origin row was relayed (%d rows)", n)
		}
		dl, err := admin.Get(ctx, pool, id)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if dl.Status != admin.DeadLetterPending {
			t.Fatalf("status = %q, want pending", dl.Status)
		}
	})

	t.Run("wrong owner_key rejected", func(t *testing.T) {
		b := uuid.New()
		lwwPurgeExec(t, pool, `INSERT INTO hs_applied_batch (peer, batch_id) VALUES ('store1', $1)`, b)
		id := insertDeadLetterRow(t, pool, b, 11,
			`[{"c":11,"seq":1,"origin":"store1","t":"app.orders","op":"I","pk":{"id":102,"store_id":"store2"},"row":{"id":102,"store_id":"store2","name":"wrong-owner"}}]`)

		err := admin.ReplayDeadLetterWithSkew(ctx, pool, id, "sec", clk, 0)
		if !errors.Is(err, wire.ErrBadBatch) {
			t.Fatalf("wrong owner_key replay err = %v, want wire.ErrBadBatch", err)
		}
		if n := lwwPurgeCount(t, pool, `SELECT count(*) FROM app.orders WHERE id = 102`); n != 0 {
			t.Fatalf("wrong owner_key row was applied (%d rows)", n)
		}
		if n := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.orders' AND pk->>'id' = '102'`); n != 0 {
			t.Fatalf("wrong owner_key row was relayed (%d rows)", n)
		}
		dl, err := admin.Get(ctx, pool, id)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if dl.Status != admin.DeadLetterPending {
			t.Fatalf("status = %q, want pending", dl.Status)
		}
	})

	t.Run("unrouted table skipped", func(t *testing.T) {
		b := uuid.New()
		lwwPurgeExec(t, pool, `INSERT INTO hs_applied_batch (peer, batch_id) VALUES ('store1', $1)`, b)
		id := insertDeadLetterRow(t, pool, b, 12,
			`[{"c":12,"seq":1,"origin":"store1","t":"app.hub_only","op":"I","pk":{"id":103},"row":{"id":103,"v":"forbidden"}}]`)

		if err := admin.ReplayDeadLetterWithSkew(ctx, pool, id, "sec", clk, 0); err != nil {
			t.Fatalf("unrouted replay err = %v, want nil (skipped)", err)
		}
		if n := lwwPurgeCount(t, pool, `SELECT count(*) FROM app.hub_only WHERE id = 103`); n != 0 {
			t.Fatalf("unrouted table row was applied (%d rows), want 0 (skipped)", n)
		}
		if n := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.hub_only'`); n != 0 {
			t.Fatalf("unrouted table row was relayed (%d rows), want 0", n)
		}
	})

	t.Run("legitimate transaction replays cleanly with peer store1", func(t *testing.T) {
		b := uuid.New()
		lwwPurgeExec(t, pool, `INSERT INTO hs_applied_batch (peer, batch_id) VALUES ('store1', $1)`, b)
		id := insertDeadLetterRow(t, pool, b, 13,
			`[{"c":13,"seq":1,"origin":"store1","t":"app.orders","op":"I","pk":{"id":104,"store_id":"store1"},"row":{"id":104,"store_id":"store1","name":"legit"}}]`)

		if err := admin.ReplayDeadLetterWithSkew(ctx, pool, id, "alice", clk, 0); err != nil {
			t.Fatalf("legitimate replay err = %v", err)
		}
		var name string
		if err := pool.QueryRow(ctx, `SELECT name FROM app.orders WHERE id = 104`).Scan(&name); err != nil {
			t.Fatalf("read applied row: %v", err)
		}
		if name != "legit" {
			t.Fatalf("name = %q, want legit", name)
		}
		if n := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.orders' AND origin = 'store1' AND pk->>'id' = '104'`); n != 1 {
			t.Fatalf("relayed outbox rows = %d, want 1", n)
		}
		if n := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_applied_batch WHERE peer = 'store1' AND batch_id <> $1`, b); n < 1 {
			t.Fatalf("replay hs_applied_batch rows for peer store1 = %d, want >= 1", n)
		}
		if n := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_applied_batch WHERE peer = 'hub'`); n != 0 {
			t.Fatalf("hs_applied_batch rows for peer hub = %d, want 0", n)
		}
		dl, err := admin.Get(ctx, pool, id)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if dl.Status != admin.DeadLetterReplayed || dl.ResolvedBy == nil || *dl.ResolvedBy != "alice" {
			t.Fatalf("resolved dead letter = %+v", dl)
		}
	})

	t.Run("purged hs_applied_batch still enforces hub owner_key and fails closed on missing origin", func(t *testing.T) {
		bPurged := uuid.New()
		// No hs_applied_batch row (simulates post-30-day janitor purge).
		badOwnerID := insertDeadLetterRow(t, pool, bPurged, 14,
			`[{"c":14,"seq":1,"origin":"store1","t":"app.orders","op":"I","pk":{"id":105,"store_id":"store2"},"row":{"id":105,"store_id":"store2","name":"bad-owner-purged"}}]`)
		if err := admin.ReplayDeadLetterWithSkew(ctx, pool, badOwnerID, "sec", clk, 0); !errors.Is(err, wire.ErrBadBatch) {
			t.Fatalf("purged wrong owner_key err = %v, want wire.ErrBadBatch", err)
		}

		noOriginID := insertDeadLetterRow(t, pool, bPurged, 15,
			`[{"c":15,"seq":1,"origin":"hub","t":"app.orders","op":"I","pk":{"id":106,"store_id":"store1"},"row":{"id":106,"store_id":"store1","name":"hub-origin"}}]`)
		if err := admin.ReplayDeadLetterWithSkew(ctx, pool, noOriginID, "sec", clk, 0); err == nil {
			t.Fatalf("purged hub-origin dead letter replay succeeded, want fail-closed error")
		}
	})
}

func TestDeadletter_SpokeReplayAllowsRelayedOrigin(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store2")

	lwwPurgeExec(t, pool, `CREATE SCHEMA app`)
	lwwPurgeExec(t, pool, `CREATE TABLE app.items (id int PRIMARY KEY, name text NOT NULL)`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('trading')`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('app.items', 'trading', 'row', ARRAY['id'])`)

	b := uuid.New()
	lwwPurgeExec(t, pool, `INSERT INTO hs_applied_batch (peer, batch_id) VALUES ('hub', $1)`, b)
	id := insertDeadLetterRow(t, pool, b, 30,
		`[{"c":30,"seq":1,"origin":"store1","t":"app.items","op":"I","pk":{"id":50},"row":{"id":50,"name":"relayed-from-store1"}}]`)

	fixed := time.Date(2026, 6, 4, 14, 0, 0, 0, time.UTC)
	if err := admin.ReplayDeadLetterWithSkew(ctx, pool, id, "spoke-op", &clock.Fake{T: fixed}, 0); err != nil {
		t.Fatalf("spoke ReplayDeadLetterWithSkew: %v", err)
	}
	var name string
	if err := pool.QueryRow(ctx, `SELECT name FROM app.items WHERE id = 50`).Scan(&name); err != nil {
		t.Fatalf("read spoke row: %v", err)
	}
	if name != "relayed-from-store1" {
		t.Fatalf("spoke row name = %q, want relayed-from-store1", name)
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_applied_batch WHERE peer = 'hub' AND batch_id <> $1`, b); got != 1 {
		t.Fatalf("spoke replay hs_applied_batch rows for peer hub = %d, want 1", got)
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_outbox`); got != 0 {
		t.Fatalf("spoke outbox rows = %d, want 0 (spokes do not relay)", got)
	}
}

func TestDeadletter_ReplayConcurrencyAndCrashRetry(t *testing.T) {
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

	fixed := time.Date(2026, 6, 4, 12, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: fixed}

	t.Run("crash after apply before resolve retries idempotently", func(t *testing.T) {
		origBatch := uuid.New()
		lwwPurgeExec(t, pool, `INSERT INTO hs_applied_batch (peer, batch_id) VALUES ('store1', $1)`, origBatch)
		id := insertDeadLetterRow(t, pool, origBatch, 20,
			`[{"c":20,"seq":1,"origin":"store1","t":"app.items","op":"I","pk":{"id":1},"row":{"id":1,"name":"from-dl"}}]`)

		if err := admin.ReplayDeadLetterWithSkew(ctx, pool, id, "op1", clk, 0); err != nil {
			t.Fatalf("first replay: %v", err)
		}
		// Simulate crash between ap.Apply commit and resolveDeadLetter:
		// hs_dead_letter is still pending, while a newer local update has already
		// landed on app.items.
		lwwPurgeExec(t, pool, `UPDATE hs_dead_letter SET status = 'pending', resolved_at = NULL, resolved_by = NULL WHERE id = $1`, id)
		lwwPurgeExec(t, pool, `UPDATE app.items SET name = 'newer-local' WHERE id = 1`)

		appliedBefore := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_applied_batch WHERE peer = 'store1'`)
		outboxBefore := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.items' AND pk->>'id' = '1'`)

		if err := admin.ReplayDeadLetterWithSkew(ctx, pool, id, "op2", clk, 0); err != nil {
			t.Fatalf("retry replay after simulated crash: %v", err)
		}

		var name string
		if err := pool.QueryRow(ctx, `SELECT name FROM app.items WHERE id = 1`).Scan(&name); err != nil {
			t.Fatalf("read app.items: %v", err)
		}
		if name != "newer-local" {
			t.Fatalf("app.items name = %q, want newer-local (retry must not double-apply)", name)
		}
		if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.items' AND pk->>'id' = '1'`); got != outboxBefore {
			t.Fatalf("outbox rows after crash-retry = %d, want %d (no double-relay)", got, outboxBefore)
		}
		if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_applied_batch WHERE peer = 'store1'`); got != appliedBefore {
			t.Fatalf("hs_applied_batch rows after crash-retry = %d, want %d (deterministic batch_id)", got, appliedBefore)
		}
		dl, err := admin.Get(ctx, pool, id)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if dl.Status != admin.DeadLetterReplayed || dl.ResolvedBy == nil || *dl.ResolvedBy != "op2" {
			t.Fatalf("dead letter after crash-retry = %+v, want replayed by op2", dl)
		}
	})

	t.Run("concurrent replays serialize without double-apply or double-relay", func(t *testing.T) {
		lwwPurgeExec(t, pool, `INSERT INTO app.items (id, name) VALUES (10, 'before')`)
		origBatch := uuid.New()
		lwwPurgeExec(t, pool, `INSERT INTO hs_applied_batch (peer, batch_id) VALUES ('store1', $1)`, origBatch)
		id := insertDeadLetterRow(t, pool, origBatch, 21,
			`[{"c":21,"seq":1,"origin":"store1","t":"app.items","op":"U","pk":{"id":10},"row":{"id":10,"name":"after"}}]`)

		// Hold a row lock on app.items id=10 so the first ReplayDeadLetterWithSkew
		// blocks inside ap.Apply while concurrent replays arrive.
		txBlock, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin blocker tx: %v", err)
		}
		defer func() { _ = txBlock.Rollback(ctx) }()
		var blockPID int32
		if err := txBlock.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&blockPID); err != nil {
			t.Fatalf("read blocker pid: %v", err)
		}
		var lockedID int
		if err := txBlock.QueryRow(ctx, `SELECT id FROM app.items WHERE id = 10 FOR UPDATE`).Scan(&lockedID); err != nil {
			t.Fatalf("lock item 10: %v", err)
		}

		const workers = 4
		errs := make([]error, workers)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[0] = admin.ReplayDeadLetterWithSkew(ctx, pool, id, "w0", clk, 0)
		}()
		waitForBlockedBackend(t, ctx, pool, blockPID)

		// Launch remaining workers while worker 0 is blocked mid-apply.
		for i := 1; i < workers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				errs[idx] = admin.ReplayDeadLetterWithSkew(ctx, pool, id, fmt.Sprintf("w%d", idx), clk, 0)
			}(i)
		}
		time.Sleep(100 * time.Millisecond)

		if err := txBlock.Rollback(ctx); err != nil {
			t.Fatalf("release blocker tx: %v", err)
		}
		wg.Wait()

		var okCount, resolvedCount int
		for i, e := range errs {
			switch {
			case e == nil:
				okCount++
			case errors.Is(e, admin.ErrDeadLetterResolved):
				resolvedCount++
			default:
				t.Errorf("worker %d unexpected err: %v", i, e)
			}
		}
		if okCount != 1 || resolvedCount != workers-1 {
			t.Fatalf("outcomes: ok=%d resolved=%d (errs=%v), want 1/%d", okCount, resolvedCount, errs, workers-1)
		}
		if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.items' AND pk->>'id' = '10'`); got != 1 {
			t.Fatalf("outbox rows for id=10 = %d, want 1 (no double-relay)", got)
		}
	})

	t.Run("concurrent replay and discard serialize cleanly", func(t *testing.T) {
		// Part 1: Replay enters first (blocked inside ap.Apply), Discard arrives concurrently.
		lwwPurgeExec(t, pool, `INSERT INTO app.items (id, name) VALUES (20, 'before')`)
		origBatch1 := uuid.New()
		lwwPurgeExec(t, pool, `INSERT INTO hs_applied_batch (peer, batch_id) VALUES ('store1', $1)`, origBatch1)
		id1 := insertDeadLetterRow(t, pool, origBatch1, 22,
			`[{"c":22,"seq":1,"origin":"store1","t":"app.items","op":"U","pk":{"id":20},"row":{"id":20,"name":"replayed"}}]`)

		txBlock1, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin blocker1: %v", err)
		}
		defer func() { _ = txBlock1.Rollback(ctx) }()
		var pid1 int32
		if err := txBlock1.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid1); err != nil {
			t.Fatalf("pid1: %v", err)
		}
		if _, err := txBlock1.Exec(ctx, `SELECT id FROM app.items WHERE id = 20 FOR UPDATE`); err != nil {
			t.Fatalf("lock item 20: %v", err)
		}

		replayDone := make(chan error, 1)
		discardDone := make(chan error, 1)
		go func() {
			replayDone <- admin.ReplayDeadLetterWithSkew(ctx, pool, id1, "replayer", clk, 0)
		}()
		waitForBlockedBackend(t, ctx, pool, pid1)

		go func() {
			discardDone <- admin.DiscardDeadLetter(ctx, pool, id1, "discarder", clk)
		}()
		time.Sleep(100 * time.Millisecond)

		if err := txBlock1.Rollback(ctx); err != nil {
			t.Fatalf("release blocker1: %v", err)
		}
		if rErr := <-replayDone; rErr != nil {
			t.Fatalf("replay err = %v, want nil", rErr)
		}
		if dErr := <-discardDone; !errors.Is(dErr, admin.ErrDeadLetterResolved) {
			t.Fatalf("concurrent discard err = %v, want ErrDeadLetterResolved", dErr)
		}
		dl1, err := admin.Get(ctx, pool, id1)
		if err != nil {
			t.Fatalf("Get id1: %v", err)
		}
		if dl1.Status != admin.DeadLetterReplayed {
			t.Fatalf("id1 status = %q, want replayed", dl1.Status)
		}

		// Part 2: Discard enters first (blocked on hs_dead_letter FOR UPDATE), Replay arrives concurrently.
		origBatch2 := uuid.New()
		lwwPurgeExec(t, pool, `INSERT INTO hs_applied_batch (peer, batch_id) VALUES ('store1', $1)`, origBatch2)
		id2 := insertDeadLetterRow(t, pool, origBatch2, 23,
			`[{"c":23,"seq":1,"origin":"store1","t":"app.items","op":"I","pk":{"id":21},"row":{"id":21,"name":"must-not-apply"}}]`)

		txBlock2, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin blocker2: %v", err)
		}
		defer func() { _ = txBlock2.Rollback(ctx) }()
		var pid2 int32
		if err := txBlock2.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid2); err != nil {
			t.Fatalf("pid2: %v", err)
		}
		if _, err := txBlock2.Exec(ctx, `SELECT id FROM hs_dead_letter WHERE id = $1 FOR UPDATE`, id2); err != nil {
			t.Fatalf("lock dead letter %d: %v", id2, err)
		}

		discardDone2 := make(chan error, 1)
		replayDone2 := make(chan error, 1)
		go func() {
			discardDone2 <- admin.DiscardDeadLetter(ctx, pool, id2, "discarder", clk)
		}()
		waitForBlockedBackend(t, ctx, pool, pid2)

		go func() {
			replayDone2 <- admin.ReplayDeadLetterWithSkew(ctx, pool, id2, "replayer", clk, 0)
		}()
		time.Sleep(100 * time.Millisecond)

		if err := txBlock2.Rollback(ctx); err != nil {
			t.Fatalf("release blocker2: %v", err)
		}
		if dErr := <-discardDone2; dErr != nil {
			t.Fatalf("discard err = %v, want nil", dErr)
		}
		if rErr := <-replayDone2; !errors.Is(rErr, admin.ErrDeadLetterResolved) {
			t.Fatalf("concurrent replay err = %v, want ErrDeadLetterResolved", rErr)
		}
		if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM app.items WHERE id = 21`); got != 0 {
			t.Fatalf("discarded dead letter row was applied (%d rows), want 0", got)
		}
		if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.items' AND pk->>'id' = '21'`); got != 0 {
			t.Fatalf("discarded dead letter row was relayed (%d rows), want 0", got)
		}
	})
}
