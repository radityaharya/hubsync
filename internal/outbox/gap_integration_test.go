//go:build integration

package outbox_test

import (
	"context"
	"errors"
	"testing"

	"hubsync/internal/outbox"
	"hubsync/internal/testutil"
)

func TestNext_DeliveryGapMarksNeedsLoad(t *testing.T) {
	ctx := context.Background()
	pool, _ := setup(t)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active')`)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', $1, 5)`, testChannel)
	seedTxn(t, ctx, pool, testChannel, 10, 1)

	c := outbox.New(outbox.Options{Pool: pool})
	b, err := c.Next(ctx, "store1", testChannel)
	if b != nil {
		t.Fatalf("Next returned batch %+v despite delivery gap", b)
	}
	if !errors.Is(err, outbox.ErrDeliveryGap) {
		t.Fatalf("Next err = %v, want ErrDeliveryGap", err)
	}
	if n := mustQueryInt(t, ctx, pool, `SELECT count(*) FROM hs_batch`); n != 0 {
		t.Fatalf("hs_batch rows = %d, want 0 (no batch cut)", n)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_node WHERE node_id = 'store1'`); got != "needs_load" {
		t.Fatalf("node status = %q, want needs_load", got)
	}
}

func TestNext_DeliveryGapUsesPurgeWatermarkForSparseCommitNumbers(t *testing.T) {
	ctx := context.Background()
	pool, _ := setup(t)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active')`)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', $1, 5)`, testChannel)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_meta (key, value) VALUES ('purge_watermark', '1'), ('purge_watermark:trading', '5')`)
	seedTxn(t, ctx, pool, testChannel, 10, 1)

	c := outbox.New(outbox.Options{Pool: pool})
	b, err := c.Next(ctx, "store1", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next with sparse commit numbers after purge = (%+v, %v), want batch", b, err)
	}
	if b.FromNo != 5 || b.ToNo != 10 {
		t.Fatalf("batch range = (%d,%d], want (5,10]", b.FromNo, b.ToNo)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_node WHERE node_id = 'store1'`); got != "active" {
		t.Fatalf("node status = %q, want active", got)
	}
}

func TestNext_DeliveryGapUsesPurgeWatermarkWhenHistoryPurged(t *testing.T) {
	ctx := context.Background()
	pool, _ := setup(t)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active')`)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', $1, 5)`, testChannel)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_meta (key, value) VALUES ('purge_watermark', '1'), ('purge_watermark:trading', '8')`)
	seedTxn(t, ctx, pool, testChannel, 10, 1)

	c := outbox.New(outbox.Options{Pool: pool})
	b, err := c.Next(ctx, "store1", testChannel)
	if b != nil || !errors.Is(err, outbox.ErrDeliveryGap) {
		t.Fatalf("Next = (%+v, %v), want ErrDeliveryGap", b, err)
	}
	if n := mustQueryInt(t, ctx, pool, `SELECT count(*) FROM hs_batch`); n != 0 {
		t.Fatalf("hs_batch rows = %d, want 0", n)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_node WHERE node_id = 'store1'`); got != "needs_load" {
		t.Fatalf("node status = %q, want needs_load", got)
	}
}

func TestNext_NoGapForFreshChannelWithNoCursor(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store-1")
	seedTxn(t, ctx, pool, testChannel, 10, 1)

	c := outbox.New(outbox.Options{Pool: pool})
	b, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next on fresh channel = (%+v, %v), want batch", b, err)
	}
	if b.FromNo != 0 || b.ToNo != 10 {
		t.Fatalf("batch range = (%d,%d], want (0,10]", b.FromNo, b.ToNo)
	}
}

func TestAck_DeliveryGapDoesNotAdvanceCursorOrAckBatch(t *testing.T) {
	ctx := context.Background()
	pool, _ := setup(t)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active')`)
	seedTxn(t, ctx, pool, testChannel, 10, 1)

	c := outbox.New(outbox.Options{Pool: pool})
	b, err := c.Next(ctx, "store1", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next before gap = (%+v, %v), want batch", b, err)
	}
	mustExec(t, ctx, pool, `
		INSERT INTO hs_meta (key, value) VALUES ('purge_watermark', '1'), ('purge_watermark:trading', '8')`)

	err = c.Ack(ctx, b.ID)
	if !errors.Is(err, outbox.ErrDeliveryGap) {
		t.Fatalf("Ack err = %v, want ErrDeliveryGap", err)
	}
	if n := mustQueryInt(t, ctx, pool, `SELECT count(*) FROM hs_cursor WHERE peer = 'store1' AND channel = $1`, testChannel); n != 0 {
		t.Fatalf("cursor rows = %d, want 0 after refused ack", n)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_batch WHERE batch_id = $1`, b.ID); got != "ready" {
		t.Fatalf("batch status = %q, want ready (not acked)", got)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_node WHERE node_id = 'store1'`); got != "needs_load" {
		t.Fatalf("node status = %q, want needs_load", got)
	}
}

// An open batch cut before a purge must not be returned once the cursor is
// behind purged history: Next marks the peer needs_load instead.
func TestNext_OpenBatchBehindPurgeMarksNeedsLoad(t *testing.T) {
	ctx := context.Background()
	pool, _ := setup(t)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active')`)
	seedTxn(t, ctx, pool, testChannel, 1, 1)
	seedTxn(t, ctx, pool, testChannel, 2, 1)

	c := outbox.New(outbox.Options{Pool: pool})
	b, err := c.Next(ctx, "store1", testChannel)
	if err != nil || b == nil {
		t.Fatalf("first Next = (%+v, %v), want an open batch", b, err)
	}
	mustExec(t, ctx, pool, `
		INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', $1, 0)
		ON CONFLICT (peer, channel) DO UPDATE SET acked_no = 0`, testChannel)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_meta (key, value) VALUES ('purge_watermark', '1'), ('purge_watermark:trading', '1')`)

	again, err := c.Next(ctx, "store1", testChannel)
	if again != nil || !errors.Is(err, outbox.ErrDeliveryGap) {
		t.Fatalf("Next on open batch behind purge = (%+v, %v), want ErrDeliveryGap", again, err)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_node WHERE node_id = 'store1'`); got != "needs_load" {
		t.Fatalf("node status = %q, want needs_load", got)
	}
}

func TestReadGap_NilQueryer(t *testing.T) {
	if _, err := outbox.ReadGap(context.Background(), nil, "store1", testChannel); err == nil {
		t.Fatal("ReadGap(nil) = nil error, want error")
	}
}

// Commit numbers are shared by all channels. Before any purge watermark
// exists, a channel whose first transaction is commit 3 (1 and 2 went to
// another channel) is not a gap for a cursor at 0.
func TestNext_NoWatermarkSparseChannelIsNotAGap(t *testing.T) {
	ctx := context.Background()
	pool, _ := setup(t)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active')`)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', $1, 0)`, testChannel)
	seedTxn(t, ctx, pool, "catalog", 1, 1)
	seedTxn(t, ctx, pool, "catalog", 2, 1)
	seedTxn(t, ctx, pool, testChannel, 3, 1)

	c := outbox.New(outbox.Options{Pool: pool})
	b, err := c.Next(ctx, "store1", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v), want a batch", b, err)
	}
	if b.FromNo != 0 || b.ToNo != 3 {
		t.Fatalf("batch range = (%d,%d], want (0,3]", b.FromNo, b.ToNo)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_node WHERE node_id = 'store1'`); got != "active" {
		t.Fatalf("node status = %q, want active", got)
	}
}

// Commit numbers are shared by all channels, so another channel retaining a
// lower commit number must not mask purged history on this channel's cursor.
// Pre-fix the no-watermark fallback compared against the global minimum
// (commit 3 here) instead of the channel's oldest retained commit (10).
func TestNext_NoWatermarkGapNotMaskedByOtherChannelLowerCommit(t *testing.T) {
	ctx := context.Background()
	pool, _ := setup(t)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active')`)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', $1, 5)`, testChannel)
	seedTxn(t, ctx, pool, "catalog", 3, 1)
	seedTxn(t, ctx, pool, testChannel, 10, 1)

	c := outbox.New(outbox.Options{Pool: pool})
	b, err := c.Next(ctx, "store1", testChannel)
	if b != nil || !errors.Is(err, outbox.ErrDeliveryGap) {
		t.Fatalf("Next = (%+v, %v), want ErrDeliveryGap", b, err)
	}
	if n := mustQueryInt(t, ctx, pool, `SELECT count(*) FROM hs_batch`); n != 0 {
		t.Fatalf("hs_batch rows = %d, want 0", n)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_node WHERE node_id = 'store1'`); got != "needs_load" {
		t.Fatalf("node status = %q, want needs_load", got)
	}
}

// The per-channel purge watermark is exact even when another channel retains
// an older commit number.
func TestNext_WatermarkIgnoresOtherChannelLowerCommit(t *testing.T) {
	ctx := context.Background()
	pool, _ := setup(t)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active')`)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', $1, 5)`, testChannel)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_meta (key, value) VALUES ('purge_watermark', '1'), ('purge_watermark:trading', '5')`)
	seedTxn(t, ctx, pool, "catalog", 3, 1)
	seedTxn(t, ctx, pool, testChannel, 10, 1)

	c := outbox.New(outbox.Options{Pool: pool})
	b, err := c.Next(ctx, "store1", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v), want batch", b, err)
	}
	if b.FromNo != 5 || b.ToNo != 10 {
		t.Fatalf("batch range = (%d,%d], want (5,10]", b.FromNo, b.ToNo)
	}
}

// After a cursor has advanced, the channel's own oldest retained commit still
// covers it even when another channel retains a lower commit number.
func TestNext_NoWatermarkChannelOwnHistoryCoversCursor(t *testing.T) {
	ctx := context.Background()
	pool, _ := setup(t)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active')`)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', $1, 5)`, testChannel)
	seedTxn(t, ctx, pool, "catalog", 3, 1)
	seedTxn(t, ctx, pool, testChannel, 1, 1)
	seedTxn(t, ctx, pool, testChannel, 10, 1)

	c := outbox.New(outbox.Options{Pool: pool})
	b, err := c.Next(ctx, "store1", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v), want batch", b, err)
	}
	if b.FromNo != 5 || b.ToNo != 10 {
		t.Fatalf("batch range = (%d,%d], want (5,10]", b.FromNo, b.ToNo)
	}
}

// A cursor exactly one below the channel's oldest retained commit has no
// purged transaction in between, even with another channel's older commit.
func TestNext_NoWatermarkOtherChannelLowerCommitBoundary(t *testing.T) {
	ctx := context.Background()
	pool, _ := setup(t)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active')`)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', $1, 5)`, testChannel)
	seedTxn(t, ctx, pool, "catalog", 3, 1)
	seedTxn(t, ctx, pool, testChannel, 6, 1)

	c := outbox.New(outbox.Options{Pool: pool})
	b, err := c.Next(ctx, "store1", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v), want batch", b, err)
	}
	if b.FromNo != 5 || b.ToNo != 6 {
		t.Fatalf("batch range = (%d,%d], want (5,6]", b.FromNo, b.ToNo)
	}
}

// An open batch must not be returned once the cursor is behind this channel's
// purged history, even if another channel retains a lower commit number
// (outbox_delivery_gap.sql).
func TestNext_OpenBatch_NoWatermarkGapNotMaskedByOtherChannelLowerCommit(t *testing.T) {
	ctx := context.Background()
	pool, _ := setup(t)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active')`)
	seedTxn(t, ctx, pool, testChannel, 10, 1)

	c := outbox.New(outbox.Options{Pool: pool})
	if b, err := c.Next(ctx, "store1", testChannel); err != nil || b == nil {
		t.Fatalf("first Next = (%+v, %v), want an open batch", b, err)
	}
	mustExec(t, ctx, pool, `
		INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', $1, 5)`, testChannel)
	seedTxn(t, ctx, pool, "catalog", 3, 1)

	again, err := c.Next(ctx, "store1", testChannel)
	if again != nil || !errors.Is(err, outbox.ErrDeliveryGap) {
		t.Fatalf("Next on open batch behind masked gap = (%+v, %v), want ErrDeliveryGap", again, err)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_node WHERE node_id = 'store1'`); got != "needs_load" {
		t.Fatalf("node status = %q, want needs_load", got)
	}
}

// Ack must refuse to advance the cursor past purged history for this channel
// even when another channel retains a lower commit number
// (outbox_batch_for_ack.sql).
func TestAck_NoWatermarkGapNotMaskedByOtherChannelLowerCommit(t *testing.T) {
	ctx := context.Background()
	pool, _ := setup(t)
	mustExec(t, ctx, pool, `
		INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active')`)
	seedTxn(t, ctx, pool, testChannel, 10, 1)

	c := outbox.New(outbox.Options{Pool: pool})
	b, err := c.Next(ctx, "store1", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v), want batch", b, err)
	}
	mustExec(t, ctx, pool, `
		INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', $1, 5)`, testChannel)
	seedTxn(t, ctx, pool, "catalog", 3, 1)

	if err := c.Ack(ctx, b.ID); !errors.Is(err, outbox.ErrDeliveryGap) {
		t.Fatalf("Ack err = %v, want ErrDeliveryGap", err)
	}
	if cur := mustQueryInt(t, ctx, pool, `SELECT acked_no FROM hs_cursor WHERE peer = 'store1' AND channel = $1`, testChannel); cur != 5 {
		t.Fatalf("cursor acked_no = %d, want 5", cur)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_batch WHERE batch_id = $1`, b.ID); got != "ready" {
		t.Fatalf("batch status = %q, want ready", got)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_node WHERE node_id = 'store1'`); got != "needs_load" {
		t.Fatalf("node status = %q, want needs_load", got)
	}
}
