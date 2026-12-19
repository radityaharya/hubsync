//go:build integration

package apply_test

import (
	"errors"
	"testing"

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
