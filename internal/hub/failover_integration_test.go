//go:build integration

package hub_test

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"hubsync/internal/hub"
	"hubsync/internal/testutil"
)

func TestFenceFailover(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	if _, err := pool.Exec(ctx, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1','trading',50)`); err != nil {
		t.Fatal(err)
	}
	epoch := func() int64 {
		var e int64
		if err := pool.QueryRow(ctx, `SELECT epoch FROM hs_cursor WHERE peer='store1' AND channel='trading'`).Scan(&e); err != nil {
			t.Fatal(err)
		}
		return e
	}

	// First start records the timeline and changes nothing.
	before := epoch()
	if bumped, err := hub.FenceFailover(ctx, pool); err != nil || bumped {
		t.Fatalf("first start = (%v, %v), want (false, nil)", bumped, err)
	}
	// Restart on the same timeline: no bump.
	if bumped, err := hub.FenceFailover(ctx, pool); err != nil || bumped {
		t.Fatalf("restart = (%v, %v), want (false, nil)", bumped, err)
	}
	if got := epoch(); got != before {
		t.Fatalf("epoch moved without a promotion: %d -> %d", before, got)
	}

	// An unacked batch and a pair with no cursor row yet must be fenced too.
	open := uuid.New()
	if _, err := pool.Exec(ctx, `INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts)
		VALUES ($1, 'store2', 'trading', 0, 5, 1, 1, 'ready', 0)`, open); err != nil {
		t.Fatal(err)
	}

	// A recorded timeline that differs from the running one is a promotion.
	if _, err := pool.Exec(ctx, `UPDATE hs_meta SET value = '00000000' WHERE key = 'hub_timeline'`); err != nil {
		t.Fatal(err)
	}
	if bumped, err := hub.FenceFailover(ctx, pool); err != nil || !bumped {
		t.Fatalf("after promotion = (%v, %v), want (true, nil)", bumped, err)
	}
	after := epoch()
	if after <= before {
		t.Fatalf("epoch after promotion = %d, want > %d", after, before)
	}
	var batchEpoch, floor int64
	if err := pool.QueryRow(ctx, `SELECT epoch FROM hs_batch WHERE batch_id = $1`, open).Scan(&batchEpoch); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT value::bigint FROM hs_meta WHERE key = 'epoch_floor'`).Scan(&floor); err != nil {
		t.Fatal(err)
	}
	if batchEpoch != floor || floor <= before {
		t.Fatalf("open batch epoch = %d, floor = %d, want equal and > %d", batchEpoch, floor, before)
	}
	// A new batch for a pair that has no cursor row takes the floor.
	var fresh int64
	if err := pool.QueryRow(ctx, `INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts, epoch)
		VALUES ($1, 'store3', 'trading', 0, 5, 1, 1, 'ready', 0,
		        GREATEST(COALESCE((SELECT epoch FROM hs_cursor WHERE peer='store3' AND channel='trading'), 1),
		                 COALESCE((SELECT value::bigint FROM hs_meta WHERE key='epoch_floor'), 1))) RETURNING epoch`, uuid.New()).Scan(&fresh); err != nil {
		t.Fatal(err)
	}
	if fresh != floor {
		t.Fatalf("batch for a cursor-less pair epoch = %d, want floor %d", fresh, floor)
	}
	// The new timeline is recorded, so a second hub does not bump again.
	if bumped, err := hub.FenceFailover(ctx, pool); err != nil || bumped {
		t.Fatalf("second hub = (%v, %v), want (false, nil)", bumped, err)
	}
	if got := epoch(); got != after {
		t.Fatalf("epoch bumped twice: %d -> %d", after, got)
	}
}

// A batch the old primary's receiver refused until it was blocked goes back to
// ready on promotion: the new epoch is what the receiver was asking for.
func TestFenceFailover_UnblocksFailedBatch(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	if bumped, err := hub.FenceFailover(ctx, pool); err != nil || bumped {
		t.Fatalf("first start = (%v, %v), want (false, nil)", bumped, err)
	}
	id := uuid.New()
	if _, err := pool.Exec(ctx, `INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts, last_error)
		VALUES ($1, 'store2', 'trading', 0, 5, 1, 1, 'failed', 11, 'position mismatch')`, id); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE hs_meta SET value = '00000000' WHERE key = 'hub_timeline'`); err != nil {
		t.Fatal(err)
	}
	if bumped, err := hub.FenceFailover(ctx, pool); err != nil || !bumped {
		t.Fatalf("after promotion = (%v, %v), want (true, nil)", bumped, err)
	}
	var status string
	var attempts int
	if err := pool.QueryRow(ctx, `SELECT status, attempts FROM hs_batch WHERE batch_id = $1`, id).Scan(&status, &attempts); err != nil {
		t.Fatal(err)
	}
	if status == "failed" || attempts != 0 {
		t.Fatalf("batch after promotion = %s/%d attempts, want sendable (not failed, 0 attempts)", status, attempts)
	}
}
