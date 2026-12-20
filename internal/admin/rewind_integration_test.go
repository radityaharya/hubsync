//go:build integration

package admin_test

import (
	"context"
	"crypto/rand"
	"errors"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/outbox"
	"hubsync/internal/wire"
)

type rewindRowCollector struct {
	rows []wire.Row
}

func (c *rewindRowCollector) WriteRow(r *wire.Row) error {
	cp := wire.Row{
		C: r.C, Seq: r.Seq, Origin: r.Origin, T: r.T, Op: r.Op,
		PK:  append([]byte(nil), r.PK...),
		Row: append([]byte(nil), r.Row...),
	}
	c.rows = append(c.rows, cp)
	return nil
}

func rewindStream(t *testing.T, ctx context.Context, c outbox.Cutter, b *outbox.Batch) []wire.Row {
	t.Helper()
	col := &rewindRowCollector{}
	n, err := c.Stream(ctx, b, col)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if n != len(col.rows) {
		t.Fatalf("Stream returned %d, writer got %d", n, len(col.rows))
	}
	return col.rows
}

func rewindSeedTxn(t *testing.T, ctx context.Context, pool *pgxpool.Pool, channel string, commitNo int64, id int, v string, startedAt time.Time) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', $1, true)`, strconv.FormatInt(commitNo, 10)); err != nil {
		t.Fatalf("set commit_no: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.rows_' || $1, '1', true)`, channel); err != nil {
		t.Fatalf("set rows: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO hs_txn (channel) VALUES ($1)`, channel); err != nil {
		t.Fatalf("insert hs_txn: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
		VALUES ($1, 'store-017', 'public.rewind_test', 'I',
		        jsonb_build_object('id', $2::int), jsonb_build_object('id', $2::int, 'v', $3::text))`,
		channel, id, v); err != nil {
		t.Fatalf("insert hs_outbox: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed: %v", err)
	}
	if _, err := pool.Exec(ctx,
		`UPDATE hs_txn SET started_at = $3 WHERE channel = $1 AND commit_no = $2`,
		channel, commitNo, startedAt); err != nil {
		t.Fatalf("set started_at %s commit %d: %v", channel, commitNo, err)
	}
}

func rewindCursor(t *testing.T, ctx context.Context, pool *pgxpool.Pool, peer, channel string) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(ctx,
		`SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = $2), 0)`,
		peer, channel).Scan(&n); err != nil {
		t.Fatalf("read cursor: %v", err)
	}
	return n
}

func rewindBatchIDs(t *testing.T, ctx context.Context, pool *pgxpool.Pool, peer, channel string) []uuid.UUID {
	t.Helper()
	rows, err := pool.Query(ctx,
		`SELECT batch_id FROM hs_batch WHERE peer = $1 AND channel = $2 ORDER BY created_at, batch_id`,
		peer, channel)
	if err != nil {
		t.Fatalf("read batches: %v", err)
	}
	defer rows.Close()
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan batch id: %v", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read batches rows: %v", err)
	}
	return ids
}

func rewindRegisterNode(t *testing.T, ctx context.Context, pool *pgxpool.Pool, node string) {
	t.Helper()
	if _, err := admin.RegisterNode(ctx, pool, node, "store", rand.Reader); err != nil {
		t.Fatalf("RegisterNode %s: %v", node, err)
	}
	if _, err := admin.RegisterNode(ctx, pool, "hub", "hub", nil); err != nil {
		t.Fatalf("RegisterNode hub: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, node); err != nil {
		t.Fatalf("activate node: %v", err)
	}
}

func TestAdminRewind_MiddleRecutAndBeforeEverything(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	const peer = "store-017"
	rewindRegisterNode(t, ctx, pool, peer)

	channels := []string{"catalog", "trading", "shared"}
	for _, ch := range channels {
		if _, err := pool.Exec(ctx, `INSERT INTO hs_channel (channel, max_rows) VALUES ($1, 1)`, ch); err != nil {
			t.Fatalf("insert channel %s: %v", ch, err)
		}
	}
	now := time.Now().UTC().Truncate(time.Second)
	base := now.Add(-10 * 24 * time.Hour)
	started := map[string][]time.Time{
		"catalog": {base, base.Add(time.Hour), base.Add(2 * time.Hour)},
		"trading": {base.Add(3 * time.Hour), base.Add(4 * time.Hour), base.Add(5 * time.Hour)},
		"shared":  {base.Add(6 * time.Hour), base.Add(7 * time.Hour), base.Add(8 * time.Hour)},
	}
	for ci, ch := range channels {
		for i := 1; i <= 3; i++ {
			rewindSeedTxn(t, ctx, pool, ch, int64(i), ci*10+i, ch+"-row-"+strconv.Itoa(i), started[ch][i-1])
		}
	}

	cutter := outbox.New(outbox.Options{Pool: pool})
	type batchRecord struct {
		batch *outbox.Batch
		rows  []wire.Row
	}
	batches := make(map[string][]batchRecord, len(channels))
	for _, ch := range channels {
		for i := 0; i < 3; i++ {
			b, err := cutter.Next(ctx, peer, ch)
			if err != nil {
				t.Fatalf("Next(%s) #%d: %v", ch, i+1, err)
			}
			if b == nil {
				t.Fatalf("Next(%s) #%d returned nil", ch, i+1)
			}
			rows := rewindStream(t, ctx, cutter, b)
			if err := cutter.Ack(ctx, b.ID); err != nil {
				t.Fatalf("Ack(%s) #%d: %v", ch, i+1, err)
			}
			batches[ch] = append(batches[ch], batchRecord{batch: b, rows: rows})
		}
		if got := rewindCursor(t, ctx, pool, peer, ch); got != 3 {
			t.Fatalf("cursor %s after draining = %d, want 3", ch, got)
		}
	}

	// Rewind to trading transaction 2's started_at: catalog is untouched,
	// trading keeps batch 1 and re-cuts batches 2 and 3, shared rewinds to 0.
	to := started["trading"][1]
	res, err := admin.Rewind(ctx, pool, peer, to, "tester")
	if err != nil {
		t.Fatalf("Rewind: %v", err)
	}
	if res.BatchesReset != 5 {
		t.Fatalf("BatchesReset = %d, want 5", res.BatchesReset)
	}
	wantChannels := map[string]admin.RewindChannel{
		"trading": {From: 3, To: 1},
		"shared":  {From: 3, To: 0},
	}
	if !reflect.DeepEqual(res.Channels, wantChannels) {
		t.Fatalf("Channels = %+v, want %+v", res.Channels, wantChannels)
	}
	if got := rewindCursor(t, ctx, pool, peer, "catalog"); got != 3 {
		t.Fatalf("catalog cursor = %d, want unchanged 3", got)
	}
	if got := rewindCursor(t, ctx, pool, peer, "trading"); got != 1 {
		t.Fatalf("trading cursor = %d, want 1", got)
	}
	if got := rewindCursor(t, ctx, pool, peer, "shared"); got != 0 {
		t.Fatalf("shared cursor = %d, want 0", got)
	}

	catalogIDs := rewindBatchIDs(t, ctx, pool, peer, "catalog")
	if len(catalogIDs) != 3 {
		t.Fatalf("catalog batches = %d, want all 3 kept", len(catalogIDs))
	}
	tradingIDs := rewindBatchIDs(t, ctx, pool, peer, "trading")
	if len(tradingIDs) != 1 || tradingIDs[0] != batches["trading"][0].batch.ID {
		t.Fatalf("trading batches after rewind = %v, want kept %s", tradingIDs, batches["trading"][0].batch.ID)
	}
	if sharedIDs := rewindBatchIDs(t, ctx, pool, peer, "shared"); len(sharedIDs) != 0 {
		t.Fatalf("shared batches after rewind = %v, want none", sharedIDs)
	}
	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM hs_node WHERE node_id = $1`, peer).Scan(&status); err != nil {
		t.Fatalf("read node status: %v", err)
	}
	if status != "active" {
		t.Fatalf("node status = %q, want unchanged active", status)
	}

	// Idempotent: a second run with the same TS changes nothing.
	res2, err := admin.Rewind(ctx, pool, peer, to, "tester")
	if err != nil {
		t.Fatalf("second Rewind: %v", err)
	}
	if res2.BatchesReset != 0 || len(res2.Channels) != 0 {
		t.Fatalf("second Rewind = %+v, want no changes", res2)
	}
	if got := rewindCursor(t, ctx, pool, peer, "trading"); got != 1 {
		t.Fatalf("trading cursor after second rewind = %d, want 1", got)
	}
	if got := rewindBatchIDs(t, ctx, pool, peer, "trading"); len(got) != 1 || got[0] != tradingIDs[0] {
		t.Fatalf("trading batches after second rewind = %v, want %v", got, tradingIDs)
	}

	// Next re-cuts exactly the transactions after the rewind point and the
	// streamed rows equal what was originally sent.
	for i := 1; i < 3; i++ {
		want := batches["trading"][i]
		b, err := cutter.Next(ctx, peer, "trading")
		if err != nil {
			t.Fatalf("Next trading #%d after rewind: %v", i+1, err)
		}
		if b == nil {
			t.Fatalf("Next trading #%d after rewind returned nil", i+1)
		}
		if b.FromNo != want.batch.FromNo || b.ToNo != want.batch.ToNo ||
			b.TxnCount != want.batch.TxnCount || b.RowCount != want.batch.RowCount {
			t.Fatalf("recut trading batch #%d = %+v, want from=%d to=%d txns=%d rows=%d",
				i+1, b, want.batch.FromNo, want.batch.ToNo, want.batch.TxnCount, want.batch.RowCount)
		}
		rows := rewindStream(t, ctx, cutter, b)
		if !reflect.DeepEqual(rows, want.rows) {
			t.Fatalf("recut trading batch #%d rows = %+v, want %+v", i+1, rows, want.rows)
		}
		if err := cutter.Ack(ctx, b.ID); err != nil {
			t.Fatalf("Ack recut trading #%d: %v", i+1, err)
		}
	}
	if b, err := cutter.Next(ctx, peer, "trading"); err != nil || b != nil {
		t.Fatalf("Next trading drained = (%+v, %v), want (nil, nil)", b, err)
	}

	for i := 0; i < 3; i++ {
		want := batches["shared"][i]
		b, err := cutter.Next(ctx, peer, "shared")
		if err != nil {
			t.Fatalf("Next shared #%d after rewind: %v", i+1, err)
		}
		if b == nil {
			t.Fatalf("Next shared #%d after rewind returned nil", i+1)
		}
		if b.FromNo != want.batch.FromNo || b.ToNo != want.batch.ToNo {
			t.Fatalf("recut shared batch #%d range = (%d,%d], want (%d,%d]",
				i+1, b.FromNo, b.ToNo, want.batch.FromNo, want.batch.ToNo)
		}
		rows := rewindStream(t, ctx, cutter, b)
		if !reflect.DeepEqual(rows, want.rows) {
			t.Fatalf("recut shared batch #%d rows = %+v, want %+v", i+1, rows, want.rows)
		}
		if err := cutter.Ack(ctx, b.ID); err != nil {
			t.Fatalf("Ack recut shared #%d: %v", i+1, err)
		}
	}
	if b, err := cutter.Next(ctx, peer, "catalog"); err != nil || b != nil {
		t.Fatalf("Next catalog after rewind = (%+v, %v), want (nil, nil)", b, err)
	}
}

func TestAdminRewind_UnackedBatchDeleted(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	const peer = "store-017"
	rewindRegisterNode(t, ctx, pool, peer)
	if _, err := pool.Exec(ctx, `INSERT INTO hs_channel (channel, max_rows) VALUES ('trading', 1)`); err != nil {
		t.Fatalf("insert channel: %v", err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	rewindSeedTxn(t, ctx, pool, "trading", 1, 1, "one", now.Add(-10*24*time.Hour))
	rewindSeedTxn(t, ctx, pool, "trading", 2, 2, "two", now.Add(-24*time.Hour))

	cutter := outbox.New(outbox.Options{Pool: pool})
	b1, err := cutter.Next(ctx, peer, "trading")
	if err != nil || b1 == nil {
		t.Fatalf("Next b1 = (%+v, %v)", b1, err)
	}
	if err := cutter.Ack(ctx, b1.ID); err != nil {
		t.Fatalf("Ack b1: %v", err)
	}
	b2, err := cutter.Next(ctx, peer, "trading")
	if err != nil || b2 == nil {
		t.Fatalf("Next b2 = (%+v, %v)", b2, err)
	}

	res, err := admin.Rewind(ctx, pool, peer, now.Add(-5*24*time.Hour), "tester")
	if err != nil {
		t.Fatalf("Rewind: %v", err)
	}
	// Transaction 2 started after the target: its batch is deleted, while the
	// cursor is already at commit_no-1 (batch 1 acks transaction 1) so it does
	// not move.
	if res.BatchesReset != 1 || len(res.Channels) != 0 {
		t.Fatalf("Rewind result = %+v, want 1 batch reset and no cursor movement", res)
	}
	ids := rewindBatchIDs(t, ctx, pool, peer, "trading")
	if len(ids) != 1 || ids[0] != b1.ID {
		t.Fatalf("batches after rewind = %v, want only %s", ids, b1.ID)
	}
	if got := rewindCursor(t, ctx, pool, peer, "trading"); got != 1 {
		t.Fatalf("cursor = %d, want 1", got)
	}
	again, err := cutter.Next(ctx, peer, "trading")
	if err != nil || again == nil {
		t.Fatalf("Next after unacked reset = (%+v, %v)", again, err)
	}
	if again.FromNo != 1 || again.ToNo != 2 {
		t.Fatalf("recut batch range = (%d,%d], want (1,2]", again.FromNo, again.ToNo)
	}
}

func TestAdminRewind_BeforeEverythingSetsCursorZero(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	const peer = "store-017"
	rewindRegisterNode(t, ctx, pool, peer)
	if _, err := pool.Exec(ctx, `INSERT INTO hs_channel (channel, max_rows) VALUES ('trading', 1)`); err != nil {
		t.Fatalf("insert channel: %v", err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	base := now.Add(-10 * 24 * time.Hour)
	for i := 1; i <= 3; i++ {
		rewindSeedTxn(t, ctx, pool, "trading", int64(i), i, "row-"+strconv.Itoa(i),
			base.Add(time.Duration(i)*time.Hour))
	}

	cutter := outbox.New(outbox.Options{Pool: pool})
	for i := 0; i < 3; i++ {
		b, err := cutter.Next(ctx, peer, "trading")
		if err != nil || b == nil {
			t.Fatalf("Next #%d = (%+v, %v)", i+1, b, err)
		}
		if err := cutter.Ack(ctx, b.ID); err != nil {
			t.Fatalf("Ack #%d: %v", i+1, err)
		}
	}
	if got := rewindCursor(t, ctx, pool, peer, "trading"); got != 3 {
		t.Fatalf("cursor before rewind = %d, want 3", got)
	}

	res, err := admin.Rewind(ctx, pool, peer, base.Add(-time.Hour), "tester")
	if err != nil {
		t.Fatalf("Rewind: %v", err)
	}
	want := map[string]admin.RewindChannel{"trading": {From: 3, To: 0}}
	if res.BatchesReset != 3 || !reflect.DeepEqual(res.Channels, want) {
		t.Fatalf("Rewind result = %+v, want 3 batches reset and %+v", res, want)
	}
	if got := rewindCursor(t, ctx, pool, peer, "trading"); got != 0 {
		t.Fatalf("cursor after rewind = %d, want 0", got)
	}
	if ids := rewindBatchIDs(t, ctx, pool, peer, "trading"); len(ids) != 0 {
		t.Fatalf("batches after rewind = %v, want none", ids)
	}

	// Next re-cuts from transaction 1 again.
	b, err := cutter.Next(ctx, peer, "trading")
	if err != nil || b == nil {
		t.Fatalf("Next after rewind = (%+v, %v)", b, err)
	}
	if b.FromNo != 0 || b.ToNo != 1 {
		t.Fatalf("recut batch range = (%d,%d], want (0,1]", b.FromNo, b.ToNo)
	}
}

func TestAdminRewind_Refusals(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	const peer = "store-017"
	rewindRegisterNode(t, ctx, pool, peer)
	past := time.Now().UTC().Add(-time.Hour)

	if _, err := admin.Rewind(ctx, pool, peer, time.Now().UTC().Add(time.Hour), "tester"); !errors.Is(err, admin.ErrRewindForward) {
		t.Fatalf("future rewind err = %v, want ErrRewindForward", err)
	}
	if _, err := admin.Rewind(ctx, pool, "store-unknown", past, "tester"); !errors.Is(err, admin.ErrNodeNotFound) {
		t.Fatalf("unknown node err = %v, want ErrNodeNotFound", err)
	}
	if _, err := admin.Rewind(ctx, pool, "hub", past, "tester"); !errors.Is(err, admin.ErrNodeNotFound) {
		t.Fatalf("hub rewind err = %v, want ErrNodeNotFound", err)
	}
}

// A cut reads its candidates, then inserts the batch. A rewind that commits in
// between must not leave a batch with the old range (it would skip the rewound
// transactions and, acked, push the cursor forward again). The open batch must
// always start at the cursor.
func TestAdminRewind_ConcurrentCutDoesNotKeepStaleRange(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	const peer = "store-017"
	rewindRegisterNode(t, ctx, pool, peer)
	if _, err := pool.Exec(ctx, `INSERT INTO hs_channel (channel, max_rows) VALUES ('trading', 1)`); err != nil {
		t.Fatalf("insert channel: %v", err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	rewindSeedTxn(t, ctx, pool, "trading", 1, 1, "one", now.Add(-10*24*time.Hour))
	rewindSeedTxn(t, ctx, pool, "trading", 2, 2, "two", now.Add(-24*time.Hour))
	rewindSeedTxn(t, ctx, pool, "trading", 3, 3, "three", now.Add(-time.Hour))

	cutter := outbox.New(outbox.Options{Pool: pool})
	for i := 0; i < 2; i++ {
		b, err := cutter.Next(ctx, peer, "trading")
		if err != nil || b == nil {
			t.Fatalf("Next %d = (%+v, %v)", i, b, err)
		}
		if err := cutter.Ack(ctx, b.ID); err != nil {
			t.Fatalf("Ack %d: %v", i, err)
		}
	}

	// An uncommitted open batch for the same peer and channel makes the cut's
	// insert wait on the unique index after its candidate query has run.
	holder, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin holder: %v", err)
	}
	defer func() { _ = holder.Rollback(context.Background()) }()
	if _, err := holder.Exec(ctx, `INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts)
		VALUES (gen_random_uuid(), $1, 'trading', 2, 3, 1, 1, 'ready', 0)`, peer); err != nil {
		t.Fatalf("holder insert: %v", err)
	}

	cutDone := make(chan error, 1)
	go func() {
		_, err := cutter.Next(ctx, peer, "trading")
		cutDone <- err
	}()
	waitForBlockedInsert(t, ctx, pool)

	rewindDone := make(chan error, 1)
	go func() {
		_, err := admin.Rewind(ctx, pool, peer, now.Add(-5*24*time.Hour), "tester")
		rewindDone <- err
	}()
	time.Sleep(500 * time.Millisecond)
	if err := holder.Rollback(ctx); err != nil {
		t.Fatalf("holder rollback: %v", err)
	}
	for _, ch := range []chan error{cutDone, rewindDone} {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("concurrent op: %v", err)
			}
		case <-time.After(20 * time.Second):
			t.Fatal("concurrent op never returned")
		}
	}

	var fromNo *int64
	if err := pool.QueryRow(ctx, `SELECT (SELECT from_no FROM hs_batch WHERE peer = $1 AND channel = 'trading' AND status IN ('ready','sent','failed'))`, peer).Scan(&fromNo); err != nil {
		t.Fatalf("read open batch: %v", err)
	}
	if cur := rewindCursor(t, ctx, pool, peer, "trading"); fromNo != nil && *fromNo != cur {
		t.Fatalf("open batch starts at %d but the cursor is %d: the cut kept a range from before the rewind", *fromNo, cur)
	}
}

func waitForBlockedInsert(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock' AND query ILIKE 'INSERT INTO hs_batch%'`).Scan(&n); err != nil {
			t.Fatalf("read pg_stat_activity: %v", err)
		}
		if n > 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("the cut's insert never blocked on the open batch")
}

// A cut waits on an open batch another transaction is writing; that
// transaction then updates the cursor (as Ack, a skip, a rewind and a reload
// all do after they have touched the batch). The cut must not hold a lock on
// the cursor while it waits, or the two wait for each other (40P01).
func TestAdminRewind_CutDoesNotHoldCursorWhileWaitingOnBatch(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	const peer = "store-018"
	rewindRegisterNode(t, ctx, pool, peer)
	if _, err := pool.Exec(ctx, `INSERT INTO hs_channel (channel, max_rows) VALUES ('trading', 1)`); err != nil {
		t.Fatalf("insert channel: %v", err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	rewindSeedTxn(t, ctx, pool, "trading", 1, 1, "one", now.Add(-2*time.Hour))
	rewindSeedTxn(t, ctx, pool, "trading", 2, 2, "two", now.Add(-time.Hour))
	cutter := outbox.New(outbox.Options{Pool: pool})
	b, err := cutter.Next(ctx, peer, "trading")
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v)", b, err)
	}
	if err := cutter.Ack(ctx, b.ID); err != nil {
		t.Fatalf("Ack: %v", err)
	}

	holder, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin holder: %v", err)
	}
	defer func() { _ = holder.Rollback(context.Background()) }()
	if _, err := holder.Exec(ctx, `INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts)
		VALUES (gen_random_uuid(), $1, 'trading', 1, 2, 1, 1, 'ready', 0)`, peer); err != nil {
		t.Fatalf("holder insert: %v", err)
	}
	cutDone := make(chan error, 1)
	go func() {
		_, err := cutter.Next(ctx, peer, "trading")
		cutDone <- err
	}()
	waitForBlockedInsert(t, ctx, pool)

	upd := make(chan error, 1)
	go func() {
		_, err := holder.Exec(ctx, `UPDATE hs_cursor SET updated_at = now() WHERE peer = $1 AND channel = 'trading'`, peer)
		upd <- err
	}()
	select {
	case err := <-upd:
		if err != nil {
			t.Fatalf("cursor update: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the cursor update waits on the cut: the cut holds the cursor while it waits on the batch")
	}
	if err := holder.Commit(ctx); err != nil {
		t.Fatalf("holder commit: %v", err)
	}
	select {
	case err := <-cutDone:
		if err != nil {
			t.Fatalf("cut: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("cut never returned")
	}
}

// A rewind can leave acked_no where it is and still bump the epoch. A cut that
// had read the old epoch must notice, or its batch carries an epoch the hub
// refuses on every resend.
func TestAdminRewind_CutRestartsWhenOnlyTheEpochMoved(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	const peer = "store-019"
	rewindRegisterNode(t, ctx, pool, peer)
	if _, err := pool.Exec(ctx, `INSERT INTO hs_channel (channel, max_rows) VALUES ('trading', 1)`); err != nil {
		t.Fatalf("insert channel: %v", err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	rewindSeedTxn(t, ctx, pool, "trading", 1, 1, "one", now.Add(-3*time.Hour))
	rewindSeedTxn(t, ctx, pool, "trading", 2, 2, "two", now.Add(-2*time.Hour))
	rewindSeedTxn(t, ctx, pool, "trading", 3, 3, "three", now.Add(-time.Hour))
	cutter := outbox.New(outbox.Options{Pool: pool})
	b, err := cutter.Next(ctx, peer, "trading")
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v)", b, err)
	}
	if err := cutter.Ack(ctx, b.ID); err != nil {
		t.Fatalf("Ack: %v", err)
	}

	holder, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin holder: %v", err)
	}
	defer func() { _ = holder.Rollback(context.Background()) }()
	if _, err := holder.Exec(ctx, `INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts)
		VALUES (gen_random_uuid(), $1, 'trading', 1, 2, 1, 1, 'ready', 0)`, peer); err != nil {
		t.Fatalf("holder insert: %v", err)
	}
	type result struct {
		b   *outbox.Batch
		err error
	}
	cutDone := make(chan result, 1)
	go func() {
		b, err := cutter.Next(ctx, peer, "trading")
		cutDone <- result{b, err}
	}()
	waitForBlockedInsert(t, ctx, pool)
	if _, err := pool.Exec(ctx, `UPDATE hs_cursor SET epoch = epoch + 1 WHERE peer = $1 AND channel = 'trading'`, peer); err != nil {
		t.Fatalf("bump epoch: %v", err)
	}
	if err := holder.Rollback(ctx); err != nil {
		t.Fatalf("holder rollback: %v", err)
	}
	var res result
	select {
	case res = <-cutDone:
	case <-time.After(20 * time.Second):
		t.Fatal("cut never returned")
	}
	if res.err != nil || res.b == nil {
		t.Fatalf("cut = (%+v, %v)", res.b, res.err)
	}
	var curEpoch int64
	if err := pool.QueryRow(ctx, `SELECT epoch FROM hs_cursor WHERE peer = $1 AND channel = 'trading'`, peer).Scan(&curEpoch); err != nil {
		t.Fatalf("read cursor epoch: %v", err)
	}
	if res.b.Epoch != curEpoch {
		t.Fatalf("batch epoch %d, cursor epoch %d: the cut kept an epoch from before the bump", res.b.Epoch, curEpoch)
	}
}
