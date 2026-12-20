//go:build integration

package apply_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"hubsync/internal/apply"
	"hubsync/internal/wire"
)

func positionBatch(t *testing.T, id uuid.UUID, epoch, from, to int64, rowID string) []byte {
	t.Helper()
	h := header(id, from, to, 1, 1)
	h.Epoch = epoch
	return encodeBatch(t, h, batchRow{
		c: to, seq: 1, table: "app.items", op: "I",
		pk: `{"id":` + rowID + `}`, row: `{"id":` + rowID + `,"name":"v` + rowID + `"}`,
	})
}

func TestApply_PositionGuard(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.items (id bigint PRIMARY KEY, name text NOT NULL)`)
	registerTable(t, pool, "app.items", "trading", "id")
	a := newApplier(t, pool)

	mustApply := func(body []byte, want apply.Result) {
		t.Helper()
		res, err := applyBatch(t, a, body)
		if err != nil || res != want {
			t.Fatalf("apply = %q, %v; want %q", res, err, want)
		}
	}
	mustReject := func(body []byte, what string) {
		t.Helper()
		_, err := applyBatch(t, a, body)
		if !errors.Is(err, wire.ErrBadBatch) {
			t.Fatalf("%s: err = %v, want bad_batch", what, err)
		}
		if !errors.Is(err, apply.ErrPositionMismatch) {
			t.Fatalf("%s: err = %v, want ErrPositionMismatch", what, err)
		}
	}
	rows := func() int { return mustCount(t, pool, `SELECT count(*) FROM app.items`) }

	// First batch of an epoch is accepted wherever it starts; the next must
	// continue exactly from it.
	mustApply(positionBatch(t, batchID1, 100, 0, 5, "1"), apply.Applied)
	mustApply(positionBatch(t, batchID2, 100, 5, 9, "2"), apply.Applied)

	// An applied batch delivered again (lost ack) is a duplicate, not a
	// position error, although its range is behind the position.
	mustApply(positionBatch(t, batchID1, 100, 0, 5, "1"), apply.Duplicate)

	// A restored sender re-cuts an old range under a new batch id: rejected,
	// nothing applied, position unchanged.
	stale := uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e70")
	mustReject(positionBatch(t, stale, 100, 0, 5, "3"), "stale re-cut")
	if got := rows(); got != 2 {
		t.Fatalf("rows after rejected stale batch = %d, want 2", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch WHERE batch_id = $1`, stale); got != 0 {
		t.Fatalf("rejected batch left an hs_applied_batch row")
	}

	// A partial overlap is stale too.
	overlap := uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e71")
	mustReject(positionBatch(t, overlap, 100, 7, 12, "4"), "partial overlap")

	// A gap inside one epoch is allowed: commit numbers are global across
	// channels, so the next batch may start above applied_to_no.
	gap := uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e72")
	mustApply(positionBatch(t, gap, 100, 20, 25, "5"), apply.Applied)

	// A lower epoch is refused; a higher epoch (deliberate rewind) restarts
	// the position and accepts a lower range.
	old := uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e73")
	mustReject(positionBatch(t, old, 99, 25, 30, "6"), "lower epoch")
	rewound := uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e74")
	mustApply(positionBatch(t, rewound, 200, 3, 8, "7"), apply.Applied)
	if got := mustCount(t, pool, `SELECT applied_to_no FROM hs_peer_position WHERE peer = $1 AND channel = 'trading'`, testPeer); got != 8 {
		t.Fatalf("applied_to_no after epoch bump = %d, want 8", got)
	}

	// Epoch 0 (dead-letter replay, hand built headers) is unguarded and leaves
	// the position alone.
	replay := uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e75")
	h := header(replay, 0, 1, 1, 1)
	body := encodeBatch(t, h, batchRow{c: 1, seq: 1, table: "app.items", op: "I", pk: `{"id":8}`, row: `{"id":8,"name":"r"}`})
	mustApply(body, apply.Applied)
	if got := mustCount(t, pool, `SELECT applied_to_no FROM hs_peer_position WHERE peer = $1 AND channel = 'trading'`, testPeer); got != 8 {
		t.Fatalf("epoch 0 batch moved the position to %d", got)
	}
}

// A node removed while its push waits on the node row lock must be refused: the
// hub would otherwise skip every row as unrouted, ack the batch and write
// position and applied-batch rows for a node that no longer exists.
func TestApply_PushFromRemovedNodeIsRefused(t *testing.T) {
	pool := unroutedSetup(t)
	mustExec(t, pool, `CREATE TABLE app.items (id bigint PRIMARY KEY, name text NOT NULL)`)
	registerTable(t, pool, "app.items", "trading", "id")
	addStoreToHubRoute(t, pool, "app.items")
	a := enforcingApplier(t, pool, false, nil)
	ctx := context.Background()

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT 1 FROM hs_node WHERE node_id = $1 FOR UPDATE`, testPeer); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM hs_node WHERE node_id = $1`, testPeer); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		body := positionBatch(t, uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e81"), 100, 0, 5, "1")
		_, err := applyBatch(t, a, body)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("apply finished while the removal held the node row: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, wire.ErrNodeBlocked) {
		t.Fatalf("apply after removal = %v, want node_blocked", err)
	}
	for _, q := range []string{`hs_peer_position`, `hs_applied_batch`} {
		if n := mustCount(t, pool, `SELECT count(*) FROM `+q); n != 0 {
			t.Fatalf("%s rows = %d after a refused push, want 0", q, n)
		}
	}
}

// A node status this build does not know (a later release added one) must not
// be let through: the gate admits only the states it knows are safe.
func TestApply_UnknownNodeStatusIsRefused(t *testing.T) {
	pool := unroutedSetup(t)
	mustExec(t, pool, `CREATE TABLE app.items (id bigint PRIMARY KEY, name text NOT NULL)`)
	registerTable(t, pool, "app.items", "trading", "id")
	addStoreToHubRoute(t, pool, "app.items")
	mustExec(t, pool, `ALTER TABLE hs_node DROP CONSTRAINT hs_node_status_check`)
	mustExec(t, pool, `UPDATE hs_node SET status = 'quarantined' WHERE node_id = $1`, testPeer)
	a := enforcingApplier(t, pool, false, nil)

	body := positionBatch(t, uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e82"), 100, 0, 5, "1")
	if _, err := applyBatch(t, a, body); !errors.Is(err, wire.ErrNodeBlocked) {
		t.Fatalf("apply from a node in an unknown status = %v, want node_blocked", err)
	}
	if n := mustCount(t, pool, `SELECT count(*) FROM app.items`); n != 0 {
		t.Fatalf("rows = %d after a refused push, want 0", n)
	}
}

// Once the 30-day retention purge has removed a batch's hs_applied_batch row,
// the batch id no longer dedupes. A late redelivery of the same batch must then
// be stopped by the position guard, and must not change any row.
func TestApply_RedeliveryAfterAppliedBatchPurge(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.items (id bigint PRIMARY KEY, name text NOT NULL)`)
	registerTable(t, pool, "app.items", "trading", "id")
	a := newApplier(t, pool)

	first := positionBatch(t, batchID1, 100, 0, 5, "1")
	if res, err := applyBatch(t, a, first); err != nil || res != apply.Applied {
		t.Fatalf("first apply = %q, %v", res, err)
	}
	if res, err := applyBatch(t, a, positionBatch(t, batchID2, 100, 5, 9, "2")); err != nil || res != apply.Applied {
		t.Fatalf("second apply = %q, %v", res, err)
	}
	mustExec(t, pool, `UPDATE app.items SET name = 'edited' WHERE id = 1`)
	mustExec(t, pool, `DELETE FROM hs_applied_batch`)

	_, err := applyBatch(t, a, first)
	if !errors.Is(err, apply.ErrPositionMismatch) {
		t.Fatalf("redelivery after purge: err = %v, want ErrPositionMismatch", err)
	}
	var name string
	if err := pool.QueryRow(context.Background(), `SELECT name FROM app.items WHERE id = 1`).Scan(&name); err != nil || name != "edited" {
		t.Fatalf("row 1 name = %q, %v; the redelivery overwrote a later edit", name, err)
	}
	if n := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); n != 0 {
		t.Fatalf("hs_applied_batch rows = %d after rejected redelivery, want 0", n)
	}
	if got := mustCount(t, pool, `SELECT applied_to_no FROM hs_peer_position WHERE peer = $1 AND channel = 'trading'`, testPeer); got != 9 {
		t.Fatalf("applied_to_no = %d, want 9", got)
	}
}

// A hub push that is mid-apply when admin node reload runs must not write the
// position row back after the reload deleted it. The apply holds a key-share
// lock on the node row, so the reload (FOR UPDATE) waits for it; once the
// node is needs_load a following batch is refused.
func TestApply_ReloadWaitsForInFlightHubApply(t *testing.T) {
	pool := unroutedSetup(t)
	mustExec(t, pool, `CREATE TABLE app.items (id bigint PRIMARY KEY, name text NOT NULL)`)
	registerTable(t, pool, "app.items", "trading", "id")
	addStoreToHubRoute(t, pool, "app.items")
	a := enforcingApplier(t, pool, false, nil)
	ctx := context.Background()

	// Hold the lock a concurrent reload would take, and flip the status as it
	// would. An apply started now has to wait for it and then see needs_load.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT 1 FROM hs_node WHERE node_id = $1 FOR UPDATE`, testPeer); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE hs_node SET status = 'needs_load' WHERE node_id = $1`, testPeer); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		body := positionBatch(t, uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e80"), 100, 0, 5, "1")
		_, err := applyBatch(t, a, body)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("apply finished while the reload held the node row: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	err = <-done
	if !errors.Is(err, wire.ErrReloadRequired) {
		t.Fatalf("apply after reload = %v, want reload_required", err)
	}
	if n := mustCount(t, pool, `SELECT count(*) FROM hs_peer_position`); n != 0 {
		t.Fatalf("hs_peer_position rows = %d after refused push, want 0", n)
	}
}
