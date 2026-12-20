//go:build integration

package outbox_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/outbox"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

const testChannel = "trading"

type rowFunc func(*wire.Row) error

func (f rowFunc) WriteRow(r *wire.Row) error { return f(r) }

func setup(t *testing.T) (*pgxpool.Pool, context.Context) {
	t.Helper()
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store-1")
	mustExec(t, ctx, pool, `CREATE TABLE public.t_ord (id int PRIMARY KEY, v text)`)
	mustExec(t, ctx, pool, `CREATE TRIGGER hs_cap_t_ord
		AFTER INSERT OR UPDATE OR DELETE ON public.t_ord
		FOR EACH ROW EXECUTE FUNCTION hs_capture_row('trading', 'id')`)
	return pool, ctx
}

func mustExec(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(ctx, sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

func insertOne(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id int, v string) {
	t.Helper()
	mustExec(t, ctx, pool, `INSERT INTO public.t_ord (id, v) VALUES ($1, $2)`, id, v)
}

func mustQueryInt(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sql string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", sql, err)
	}
	return n
}

func mustQueryString(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sql string, args ...any) string {
	t.Helper()
	var s string
	if err := pool.QueryRow(ctx, sql, args...).Scan(&s); err != nil {
		t.Fatalf("query %q: %v", sql, err)
	}
	return s
}

// seedTxn inserts one visible hs_txn row with a chosen commit_no and
// row_count without creating hs_outbox rows, for batching-only tests.
func seedTxn(t *testing.T, ctx context.Context, pool *pgxpool.Pool, channel string, commitNo, rowCount int64) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed txn: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', $1, true)`, strconv.FormatInt(commitNo, 10)); err != nil {
		t.Fatalf("set commit_no: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.rows_' || $1, $2, true)`, channel, strconv.FormatInt(rowCount, 10)); err != nil {
		t.Fatalf("set rows setting: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO hs_txn (channel) VALUES ($1)`, channel); err != nil {
		t.Fatalf("insert hs_txn: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed txn: %v", err)
	}
}

func streamRows(t *testing.T, ctx context.Context, c outbox.Cutter, b *outbox.Batch) ([]wire.Row, int) {
	t.Helper()
	var rows []wire.Row
	n, err := c.Stream(ctx, b, rowFunc(func(r *wire.Row) error {
		cp := wire.Row{
			C: r.C, Seq: r.Seq, Origin: r.Origin, T: r.T, Op: r.Op,
			PK:  append([]byte(nil), r.PK...),
			Row: append([]byte(nil), r.Row...),
		}
		rows = append(rows, cp)
		return nil
	}))
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	return rows, n
}

func encodeBatch(t *testing.T, ctx context.Context, c outbox.Cutter, b *outbox.Batch) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := wire.NewEncoder(&buf)
	hdr := &wire.Header{
		BatchID:       b.ID,
		Node:          "store-1",
		Channel:       b.Channel,
		SchemaVersion: 1,
		FromNo:        b.FromNo,
		ToNo:          b.ToNo,
		TxnCount:      b.TxnCount,
		RowCount:      b.RowCount,
	}
	if err := enc.WriteHeader(hdr); err != nil {
		t.Fatalf("WriteHeader: %v", err)
	}
	if _, err := c.Stream(ctx, b, enc); err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if err := enc.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	return buf.Bytes()
}

func hashBatch(t *testing.T, ctx context.Context, c outbox.Cutter, b *outbox.Batch) [32]byte {
	t.Helper()
	h := sha256.New()
	enc := wire.NewEncoder(h)
	hdr := &wire.Header{
		BatchID:       b.ID,
		Node:          "store-1",
		Channel:       b.Channel,
		SchemaVersion: 1,
		FromNo:        b.FromNo,
		ToNo:          b.ToNo,
		TxnCount:      b.TxnCount,
		RowCount:      b.RowCount,
	}
	if err := enc.WriteHeader(hdr); err != nil {
		t.Fatalf("WriteHeader: %v", err)
	}
	if _, err := c.Stream(ctx, b, enc); err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if err := enc.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func commitNoOfRow(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id int) int64 {
	t.Helper()
	return mustQueryInt(t, ctx, pool, `
		SELECT t.commit_no
		FROM hs_outbox o
		JOIN hs_txn t ON t.day = o.day AND t.txid = o.txid AND t.channel = o.channel
		WHERE o.channel = $1 AND o.row_data->>'id' = $2`, testChannel, strconv.Itoa(id))
}

// TestTORD1_OpenTxnDoesNotBlockLaterCommit checks the commit ticket: T1
// inserts first and commits after T2; T2 gets the lower commit number and both
// are delivered in commit order with nothing skipped.
func TestTORD1_OpenTxnDoesNotBlockLaterCommit(t *testing.T) {
	pool, ctx := setup(t)
	dsn := testutil.DSN(t, pool)

	conn1, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect conn1: %v", err)
	}
	defer func() { _ = conn1.Close(ctx) }()
	conn2, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect conn2: %v", err)
	}
	defer func() { _ = conn2.Close(ctx) }()

	tx1, err := conn1.Begin(ctx)
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	if _, err := tx1.Exec(ctx, `INSERT INTO public.t_ord (id, v) VALUES (1, 't1')`); err != nil {
		t.Fatalf("tx1 insert: %v", err)
	}

	tx2, err := conn2.Begin(ctx)
	if err != nil {
		t.Fatalf("begin tx2: %v", err)
	}
	if _, err := tx2.Exec(ctx, `INSERT INTO public.t_ord (id, v) VALUES (2, 't2')`); err != nil {
		t.Fatalf("tx2 insert: %v", err)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatalf("commit tx2: %v", err)
	}

	// T1 is still open: its hs_txn row has no commit number and is invisible
	// to other sessions, while T2 is visible with the next commit number.
	if n := mustQueryInt(t, ctx, pool, `SELECT count(*) FROM hs_txn WHERE channel = $1 AND commit_no IS NOT NULL`, testChannel); n != 1 {
		t.Fatalf("visible committed txns before T1 commits = %d, want 1", n)
	}

	c := outbox.New(outbox.Options{Pool: pool})
	b1, err := c.Next(ctx, "hub", testChannel)
	if err != nil {
		t.Fatalf("Next first: %v", err)
	}
	if b1 == nil {
		t.Fatal("Next first returned nil while T2 was committed")
	}
	if b1.TxnCount != 1 || b1.RowCount != 1 || b1.FromNo != 0 {
		t.Fatalf("batch1 = %+v, want txn_count=1 row_count=1 from_no=0", b1)
	}
	rows1, n1 := streamRows(t, ctx, c, b1)
	if n1 != 1 || len(rows1) != 1 {
		t.Fatalf("stream1 count = %d rows=%d, want 1", n1, len(rows1))
	}
	if !bytes.Contains(rows1[0].Row, []byte("t2")) {
		t.Fatalf("stream1 row = %s, want t2", rows1[0].Row)
	}
	if err := c.Ack(ctx, b1.ID); err != nil {
		t.Fatalf("Ack batch1: %v", err)
	}

	if err := tx1.Commit(ctx); err != nil {
		t.Fatalf("commit tx1: %v", err)
	}
	t2No := commitNoOfRow(t, ctx, pool, 2)
	t1No := commitNoOfRow(t, ctx, pool, 1)
	if t2No >= t1No {
		t.Fatalf("commit numbers t2=%d t1=%d, want t2 < t1", t2No, t1No)
	}

	b2, err := c.Next(ctx, "hub", testChannel)
	if err != nil {
		t.Fatalf("Next second: %v", err)
	}
	if b2 == nil {
		t.Fatal("Next second returned nil while T1 was committed")
	}
	if b2.FromNo != b1.ToNo || b2.ToNo != t1No || b2.TxnCount != 1 || b2.RowCount != 1 {
		t.Fatalf("batch2 = %+v, want from=%d to=%d txn=1 row=1", b2, b1.ToNo, t1No)
	}
	rows2, _ := streamRows(t, ctx, c, b2)
	if len(rows2) != 1 || !bytes.Contains(rows2[0].Row, []byte("t1")) {
		t.Fatalf("stream2 rows = %+v, want only t1", rows2)
	}
	if err := c.Ack(ctx, b2.ID); err != nil {
		t.Fatalf("Ack batch2: %v", err)
	}
	empty, err := c.Next(ctx, "hub", testChannel)
	if err != nil || empty != nil {
		t.Fatalf("Next third = (%+v, %v), want (nil, nil)", empty, err)
	}
}

// TestTORD3_LongOpenTransactionDoesNotBlock keeps one transaction open while
// three later transactions commit, batch and ack; the long transaction syncs
// only after it commits.
func TestTORD3_LongOpenTransactionDoesNotBlock(t *testing.T) {
	pool, ctx := setup(t)
	dsn := testutil.DSN(t, pool)
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatalf("begin long tx: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO public.t_ord (id, v) VALUES (1, 'long')`); err != nil {
		t.Fatalf("long insert: %v", err)
	}

	for id := 2; id <= 4; id++ {
		insertOne(t, ctx, pool, id, fmt.Sprintf("short-%d", id))
	}

	c := outbox.New(outbox.Options{Pool: pool})
	b1, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b1 == nil {
		t.Fatalf("Next = (%+v, %v), want batch of the 3 short txns", b1, err)
	}
	if b1.TxnCount != 3 || b1.RowCount != 3 || b1.FromNo != 0 || b1.ToNo != 3 {
		t.Fatalf("batch1 = %+v, want 3 short txns through commit_no 3", b1)
	}
	rows, n := streamRows(t, ctx, c, b1)
	if n != 3 || len(rows) != 3 {
		t.Fatalf("stream1 count = %d rows=%d, want 3", n, len(rows))
	}
	for i, r := range rows {
		if r.C != int64(i+1) {
			t.Errorf("row %d C = %d, want %d", i, r.C, i+1)
		}
	}
	if err := c.Ack(ctx, b1.ID); err != nil {
		t.Fatalf("Ack: %v", err)
	}

	// The long transaction has no commit number yet, so nothing is pending.
	bNone, err := c.Next(ctx, "hub", testChannel)
	if err != nil || bNone != nil {
		t.Fatalf("Next while long tx open = (%+v, %v), want (nil, nil)", bNone, err)
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit long tx: %v", err)
	}
	longNo := commitNoOfRow(t, ctx, pool, 1)
	if longNo != 4 {
		t.Fatalf("long tx commit_no = %d, want 4", longNo)
	}
	b2, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b2 == nil {
		t.Fatalf("Next after long commit = (%+v, %v)", b2, err)
	}
	if b2.FromNo != b1.ToNo || b2.ToNo != longNo || b2.TxnCount != 1 || b2.RowCount != 1 {
		t.Fatalf("batch2 = %+v, want from=%d to=%d txn=1 row=1", b2, b1.ToNo, longNo)
	}
	rows2, _ := streamRows(t, ctx, c, b2)
	if len(rows2) != 1 || !bytes.Contains(rows2[0].Row, []byte("long")) {
		t.Fatalf("stream2 rows = %+v, want the long row", rows2)
	}
	if err := c.Ack(ctx, b2.ID); err != nil {
		t.Fatalf("Ack batch2: %v", err)
	}
}

// TestTORD4_AbortedTxnLeavesGap checks that a rolled-back transaction leaves
// no registration or outbox rows, and that a missing commit number (a gap) is
// passed by the cursor without stalling or losing later transactions.
func TestTORD4_AbortedTxnLeavesGap(t *testing.T) {
	pool, ctx := setup(t)
	insertOne(t, ctx, pool, 1, "first")

	c := outbox.New(outbox.Options{Pool: pool})
	b1, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b1 == nil {
		t.Fatalf("Next first = (%+v, %v)", b1, err)
	}
	if err := c.Ack(ctx, b1.ID); err != nil {
		t.Fatalf("Ack first: %v", err)
	}

	// A rolled-back capturing transaction leaves no outbox and no hs_txn row.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO public.t_ord (id, v) VALUES (2, 'rolled-back')`); err != nil {
		t.Fatalf("insert rolled-back row: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if n := mustQueryInt(t, ctx, pool, `SELECT count(*) FROM hs_outbox WHERE channel = $1 AND row_data->>'id' = '2'`, testChannel); n != 0 {
		t.Fatalf("outbox rows after rollback = %d, want 0", n)
	}
	if n := mustQueryInt(t, ctx, pool, `SELECT count(*) FROM hs_txn WHERE channel = $1`, testChannel); n != 1 {
		t.Fatalf("hs_txn rows after rollback = %d, want 1", n)
	}

	// Consume a commit number to create a gap, as an aborted commit would.
	gap := mustQueryInt(t, ctx, pool, `SELECT nextval('hs_commit_seq')`)
	if gap != b1.ToNo+1 {
		t.Fatalf("gap commit_no = %d, want %d", gap, b1.ToNo+1)
	}
	insertOne(t, ctx, pool, 3, "after-gap")
	afterNo := commitNoOfRow(t, ctx, pool, 3)
	if afterNo <= gap {
		t.Fatalf("txn after gap commit_no = %d, want > %d", afterNo, gap)
	}

	b2, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b2 == nil {
		t.Fatalf("Next after gap = (%+v, %v)", b2, err)
	}
	if b2.FromNo != b1.ToNo || b2.ToNo != afterNo || b2.TxnCount != 1 || b2.RowCount != 1 {
		t.Fatalf("batch after gap = %+v, want from=%d to=%d", b2, b1.ToNo, afterNo)
	}
	rows, _ := streamRows(t, ctx, c, b2)
	if len(rows) != 1 || rows[0].C != afterNo || !bytes.Contains(rows[0].Row, []byte("after-gap")) {
		t.Fatalf("stream after gap rows = %+v, want only id 3 at c=%d", rows, afterNo)
	}
	if err := c.Ack(ctx, b2.ID); err != nil {
		t.Fatalf("Ack after gap: %v", err)
	}
	if cur := mustQueryInt(t, ctx, pool, `SELECT acked_no FROM hs_cursor WHERE peer = 'hub' AND channel = $1`, testChannel); cur != afterNo {
		t.Fatalf("acked_no after gap batch = %d, want %d", cur, afterNo)
	}
	if b, err := c.Next(ctx, "hub", testChannel); err != nil || b != nil {
		t.Fatalf("Next after draining gap = (%+v, %v), want (nil, nil)", b, err)
	}
}

// TestTORD5_SavepointRollbackLeavesNothing checks that capture inside a
// rolled-back savepoint leaves no rows and no registration behind, both when
// the savepoint was the only capture and when an outer capture survives.
func TestTORD5_SavepointRollbackLeavesNothing(t *testing.T) {
	pool, ctx := setup(t)

	// Only capture is inside the rolled-back savepoint.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec(ctx, `SAVEPOINT sp`); err != nil {
		t.Fatalf("savepoint: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO public.t_ord (id, v) VALUES (1, 'gone')`); err != nil {
		t.Fatalf("insert 1: %v", err)
	}
	if _, err := tx.Exec(ctx, `ROLLBACK TO SAVEPOINT sp`); err != nil {
		t.Fatalf("rollback to savepoint: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit outer: %v", err)
	}
	if n := mustQueryInt(t, ctx, pool, `SELECT count(*) FROM hs_outbox WHERE channel = $1`, testChannel); n != 0 {
		t.Fatalf("hs_outbox rows = %d, want 0", n)
	}
	if n := mustQueryInt(t, ctx, pool, `SELECT count(*) FROM hs_txn WHERE channel = $1`, testChannel); n != 0 {
		t.Fatalf("hs_txn rows = %d, want 0", n)
	}

	c := outbox.New(outbox.Options{Pool: pool})
	if b, err := c.Next(ctx, "hub", testChannel); err != nil || b != nil {
		t.Fatalf("Next after fully rolled-back savepoint = (%+v, %v), want (nil, nil)", b, err)
	}

	// Outer capture survives; the savepoint's second capture disappears.
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin second: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO public.t_ord (id, v) VALUES (10, 'outer')`); err != nil {
		t.Fatalf("insert outer: %v", err)
	}
	if _, err := tx.Exec(ctx, `SAVEPOINT sp`); err != nil {
		t.Fatalf("savepoint second: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO public.t_ord (id, v) VALUES (11, 'inner')`); err != nil {
		t.Fatalf("insert inner: %v", err)
	}
	if _, err := tx.Exec(ctx, `ROLLBACK TO SAVEPOINT sp`); err != nil {
		t.Fatalf("rollback to savepoint second: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit second: %v", err)
	}

	b, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v)", b, err)
	}
	if b.TxnCount != 1 || b.RowCount != 1 {
		t.Fatalf("batch = %+v, want txn_count=1 row_count=1", b)
	}
	rows, n := streamRows(t, ctx, c, b)
	if n != 1 || len(rows) != 1 || !bytes.Contains(rows[0].Row, []byte("outer")) {
		t.Fatalf("stream = %d %+v, want only the outer row", n, rows)
	}
}

// TestTBATCH1_ResendIdentical checks resend: Next returns the same batch id
// and range while unacked (ready or sent), and Stream yields byte-identical
// rows on every call.
func TestTBATCH1_ResendIdentical(t *testing.T) {
	pool, ctx := setup(t)
	for id := 1; id <= 3; id++ {
		insertOne(t, ctx, pool, id, fmt.Sprintf("r%d", id))
	}
	fake := &clock.Fake{T: time.Date(2026, 12, 16, 10, 11, 12, 0, time.UTC)}
	c := outbox.New(outbox.Options{Pool: pool, Clock: fake})

	b1, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b1 == nil {
		t.Fatalf("Next 1 = (%+v, %v)", b1, err)
	}
	if b1.ID == uuid.Nil {
		t.Fatal("batch id is nil")
	}
	if b1.ID.Version() != 7 {
		t.Errorf("batch id version = %d, want 7 (UUIDv7)", b1.ID.Version())
	}
	if b1.TxnCount != 3 || b1.RowCount != 3 || b1.Status != "ready" || b1.Attempts != 0 || b1.Peer != "hub" || b1.Channel != testChannel {
		t.Fatalf("batch1 = %+v", b1)
	}
	if got := mustQueryInt(t, ctx, pool, `SELECT count(*) FROM hs_batch WHERE batch_id = $1 AND created_at = $2`, b1.ID, fake.T); got != 1 {
		t.Fatalf("created_at not taken from injected Clock (rows matching = %d)", got)
	}

	b2, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b2 == nil {
		t.Fatalf("Next 2 = (%+v, %v)", b2, err)
	}
	if b2.ID != b1.ID || b2.FromNo != b1.FromNo || b2.ToNo != b1.ToNo || b2.TxnCount != b1.TxnCount || b2.RowCount != b1.RowCount {
		t.Fatalf("Next 2 = %+v, want unchanged %+v", b2, b1)
	}

	first := encodeBatch(t, ctx, c, b1)
	second := encodeBatch(t, ctx, c, b2)
	if !bytes.Equal(first, second) {
		t.Fatalf("Stream not byte-identical across resends:\nfirst:  %q\nsecond: %q", first, second)
	}

	if err := c.MarkSent(ctx, b1.ID); err != nil {
		t.Fatalf("MarkSent: %v", err)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_batch WHERE batch_id = $1`, b1.ID); got != "sent" {
		t.Fatalf("status after MarkSent = %q, want sent", got)
	}
	if got := mustQueryInt(t, ctx, pool, `SELECT attempts FROM hs_batch WHERE batch_id = $1`, b1.ID); got != 0 {
		t.Fatalf("attempts after MarkSent = %d, want 0", got)
	}

	b3, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b3 == nil {
		t.Fatalf("Next 3 = (%+v, %v)", b3, err)
	}
	if b3.ID != b1.ID || b3.FromNo != b1.FromNo || b3.ToNo != b1.ToNo || b3.Status != "sent" {
		t.Fatalf("Next after MarkSent = %+v, want same batch with status sent", b3)
	}
	third := encodeBatch(t, ctx, c, b3)
	if !bytes.Equal(first, third) {
		t.Fatalf("Stream changed after MarkSent:\nfirst: %q\nthird: %q", first, third)
	}
}

// TestTBATCH2_LargeTxnOneBatch checks that a transaction larger than the
// channel's max_rows is still sent as one whole batch and does not take the
// following transaction with it.
func TestTBATCH2_LargeTxnOneBatch(t *testing.T) {
	pool, ctx := setup(t)
	mustExec(t, ctx, pool, `INSERT INTO hs_channel (channel, max_rows) VALUES ($1, 5)`, testChannel)

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin big txn: %v", err)
	}
	for id := 1; id <= 12; id++ {
		if _, err := tx.Exec(ctx, `INSERT INTO public.t_ord (id, v) VALUES ($1, $2)`, id, fmt.Sprintf("big-%d", id)); err != nil {
			t.Fatalf("big insert %d: %v", id, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit big txn: %v", err)
	}
	bigNo := commitNoOfRow(t, ctx, pool, 1)

	tx2, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin small txn: %v", err)
	}
	for id := 100; id <= 101; id++ {
		if _, err := tx2.Exec(ctx, `INSERT INTO public.t_ord (id, v) VALUES ($1, $2)`, id, "small"); err != nil {
			t.Fatalf("small insert: %v", err)
		}
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatalf("commit small txn: %v", err)
	}
	smallNo := commitNoOfRow(t, ctx, pool, 100)

	c := outbox.New(outbox.Options{Pool: pool})
	b1, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b1 == nil {
		t.Fatalf("Next large = (%+v, %v)", b1, err)
	}
	if b1.TxnCount != 1 || b1.RowCount != 12 || b1.FromNo != 0 || b1.ToNo != bigNo {
		t.Fatalf("large batch = %+v, want one txn of 12 rows to_no=%d", b1, bigNo)
	}
	rows, n := streamRows(t, ctx, c, b1)
	if n != 12 || len(rows) != 12 {
		t.Fatalf("large stream = %d rows=%d, want 12", n, len(rows))
	}
	for _, r := range rows {
		if r.C != bigNo {
			t.Errorf("large row C = %d, want %d", r.C, bigNo)
		}
	}
	if err := c.Ack(ctx, b1.ID); err != nil {
		t.Fatalf("Ack large: %v", err)
	}

	b2, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b2 == nil {
		t.Fatalf("Next small = (%+v, %v)", b2, err)
	}
	if b2.FromNo != bigNo || b2.ToNo != smallNo || b2.TxnCount != 1 || b2.RowCount != 2 {
		t.Fatalf("small batch = %+v, want next txn only (from=%d to=%d rows=2)", b2, bigNo, smallNo)
	}
}

// TestTBATCH3_NeverSplitsTransaction is a seeded property test over random
// transaction sizes and channel max_rows values: batches cover whole commit
// numbers, never overlap, and stop at a transaction boundary.
func TestTBATCH3_NeverSplitsTransaction(t *testing.T) {
	pool, ctx := setup(t)
	c := outbox.New(outbox.Options{Pool: pool})

	for seed := uint64(1); seed <= 10; seed++ {
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
			mustExec(t, ctx, pool, `TRUNCATE hs_batch, hs_cursor, hs_txn, hs_outbox`)
			rng := rand.New(rand.NewPCG(seed, seed*17+1))

			nTxns := 10 + int(rng.IntN(20))
			rowCounts := make(map[int64]int, nTxns)
			for i := 1; i <= nTxns; i++ {
				commitNo := int64(i)
				rows := 1 + rng.IntN(30)
				seedTxn(t, ctx, pool, testChannel, commitNo, int64(rows))
				rowCounts[commitNo] = rows
			}

			maxRows := 1 + rng.IntN(40)
			switch seed % 4 {
			case 1:
				maxRows = 1
			case 2:
				maxRows = 1000
			}
			mustExec(t, ctx, pool, `
				INSERT INTO hs_channel (channel, max_rows) VALUES ($1, $2)
				ON CONFLICT (channel) DO UPDATE SET max_rows = EXCLUDED.max_rows`,
				testChannel, maxRows)

			seen := make(map[int64]int, nTxns)
			prevTo := int64(0)
			for {
				b, err := c.Next(ctx, "hub", testChannel)
				if err != nil {
					t.Fatalf("Next: %v", err)
				}
				if b == nil {
					break
				}
				if b.FromNo != prevTo {
					t.Fatalf("batch from_no = %d, want previous to_no %d (batch %+v)", b.FromNo, prevTo, b)
				}
				if b.ToNo <= b.FromNo {
					t.Fatalf("batch range (%d, %d] is empty or reversed", b.FromNo, b.ToNo)
				}
				if _, ok := rowCounts[b.ToNo]; !ok {
					t.Fatalf("batch to_no %d is not a transaction commit boundary", b.ToNo)
				}
				sum := 0
				count := 0
				for cn := b.FromNo + 1; cn <= b.ToNo; cn++ {
					rc, ok := rowCounts[cn]
					if !ok {
						t.Fatalf("batch range (%d, %d] includes non-transaction commit_no %d", b.FromNo, b.ToNo, cn)
					}
					seen[cn]++
					if seen[cn] > 1 {
						t.Fatalf("commit_no %d appears in more than one batch", cn)
					}
					sum += rc
					count++
				}
				if b.TxnCount != count {
					t.Fatalf("batch txn_count = %d, want %d for range (%d, %d]", b.TxnCount, count, b.FromNo, b.ToNo)
				}
				if b.RowCount != sum {
					t.Fatalf("batch row_count = %d, want %d (sum over range)", b.RowCount, sum)
				}
				if int64(b.RowCount) > int64(maxRows) && b.TxnCount != 1 {
					t.Fatalf("batch row_count = %d > max_rows %d with txn_count=%d", b.RowCount, maxRows, b.TxnCount)
				}
				next := b.ToNo + 1
				if rc, ok := rowCounts[next]; ok {
					if int64(b.RowCount)+int64(rc) <= int64(maxRows) {
						t.Fatalf("batch stopped early: rows=%d + next=%d <= max_rows=%d", b.RowCount, rc, maxRows)
					}
				}
				if err := c.Ack(ctx, b.ID); err != nil {
					t.Fatalf("Ack: %v", err)
				}
				prevTo = b.ToNo
			}
			if int(prevTo) != nTxns {
				t.Fatalf("drained through commit_no %d, want %d", prevTo, nTxns)
			}
			for cn := range rowCounts {
				if seen[cn] != 1 {
					t.Fatalf("commit_no %d appeared in %d batches, want 1", cn, seen[cn])
				}
			}
		})
	}
}

// TestAck_Idempotent checks Ack sets status, acked_at and the cursor once, and
// a second Ack is a no-op success; an unknown id is an error.
func TestAck_Idempotent(t *testing.T) {
	pool, ctx := setup(t)
	insertOne(t, ctx, pool, 1, "a")
	fake := &clock.Fake{T: time.Date(2026, 12, 16, 3, 4, 5, 0, time.UTC)}
	c := outbox.New(outbox.Options{Pool: pool, Clock: fake})

	b, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v)", b, err)
	}
	fake.Advance(time.Minute)
	if err := c.Ack(ctx, b.ID); err != nil {
		t.Fatalf("Ack first: %v", err)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_batch WHERE batch_id = $1`, b.ID); got != "acked" {
		t.Fatalf("status = %q, want acked", got)
	}
	var ackedAt time.Time
	if err := pool.QueryRow(ctx, `SELECT acked_at FROM hs_batch WHERE batch_id = $1`, b.ID).Scan(&ackedAt); err != nil {
		t.Fatalf("scan acked_at: %v", err)
	}
	if !ackedAt.Equal(fake.T) {
		t.Fatalf("acked_at = %v, want %v", ackedAt, fake.T)
	}
	if cur := mustQueryInt(t, ctx, pool, `SELECT acked_no FROM hs_cursor WHERE peer = 'hub' AND channel = $1`, testChannel); cur != b.ToNo {
		t.Fatalf("acked_no = %d, want %d", cur, b.ToNo)
	}

	fake.Advance(time.Minute)
	if err := c.Ack(ctx, b.ID); err != nil {
		t.Fatalf("Ack second (idempotent): %v", err)
	}
	var ackedAt2 time.Time
	if err := pool.QueryRow(ctx, `SELECT acked_at FROM hs_batch WHERE batch_id = $1`, b.ID).Scan(&ackedAt2); err != nil {
		t.Fatalf("scan acked_at second: %v", err)
	}
	if !ackedAt2.Equal(ackedAt) {
		t.Fatalf("acked_at changed on idempotent Ack: %v -> %v", ackedAt, ackedAt2)
	}
	if cur := mustQueryInt(t, ctx, pool, `SELECT acked_no FROM hs_cursor WHERE peer = 'hub' AND channel = $1`, testChannel); cur != b.ToNo {
		t.Fatalf("acked_no after second Ack = %d, want %d", cur, b.ToNo)
	}

	err = c.Ack(ctx, uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f"))
	if err == nil {
		t.Fatal("Ack unknown id returned nil")
	}
	if !errors.Is(err, outbox.ErrBatchNotFound) {
		t.Fatalf("Ack unknown id error = %v, want ErrBatchNotFound", err)
	}
}

// TestAck_CursorOnlyMovesForward checks the cursor uses GREATEST and never
// moves backward when an older batch is acked after a newer one.
func TestAck_CursorOnlyMovesForward(t *testing.T) {
	pool, ctx := setup(t)
	mustExec(t, ctx, pool, `INSERT INTO hs_channel (channel, max_rows) VALUES ($1, 1)`, testChannel)
	insertOne(t, ctx, pool, 1, "one")
	insertOne(t, ctx, pool, 2, "two")
	c := outbox.New(outbox.Options{Pool: pool})

	b1, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b1 == nil || b1.ToNo != 1 {
		t.Fatalf("batch1 = (%+v, %v), want to_no=1", b1, err)
	}
	if err := c.Ack(ctx, b1.ID); err != nil {
		t.Fatalf("Ack batch1: %v", err)
	}
	b2, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b2 == nil || b2.FromNo != 1 || b2.ToNo != 2 {
		t.Fatalf("batch2 = (%+v, %v), want (1,2]", b2, err)
	}
	if err := c.Ack(ctx, b2.ID); err != nil {
		t.Fatalf("Ack batch2: %v", err)
	}
	if cur := mustQueryInt(t, ctx, pool, `SELECT acked_no FROM hs_cursor WHERE peer = 'hub' AND channel = $1`, testChannel); cur != 2 {
		t.Fatalf("acked_no = %d, want 2", cur)
	}

	// An older unacked batch (to_no=1) is acked now; the cursor must stay 2.
	oldID := uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f")
	mustExec(t, ctx, pool, `
		INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts)
		VALUES ($1, 'hub', $2, 0, 1, 1, 1, 'ready', 0)`, oldID, testChannel)
	if err := c.Ack(ctx, oldID); err != nil {
		t.Fatalf("Ack older batch: %v", err)
	}
	if cur := mustQueryInt(t, ctx, pool, `SELECT acked_no FROM hs_cursor WHERE peer = 'hub' AND channel = $1`, testChannel); cur != 2 {
		t.Fatalf("acked_no after older batch ack = %d, want 2 (GREATEST)", cur)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_batch WHERE batch_id = $1`, oldID); got != "acked" {
		t.Fatalf("status of acked older batch = %q, want acked", got)
	}
	if b, err := c.Next(ctx, "hub", testChannel); err != nil || b != nil {
		t.Fatalf("Next after drain = (%+v, %v), want (nil, nil)", b, err)
	}
}

// TestNext_ConcurrentCallsReturnSameBatch starts several Next calls together:
// all must observe the same open batch and only one hs_batch row is created.
func TestNext_ConcurrentCallsReturnSameBatch(t *testing.T) {
	pool, ctx := setup(t)
	insertOne(t, ctx, pool, 1, "a")
	insertOne(t, ctx, pool, 2, "b")
	c := outbox.New(outbox.Options{Pool: pool})

	const callers = 8
	start := make(chan struct{})
	results := make([]*outbox.Batch, callers)
	errs := make([]error, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i], errs[i] = c.Next(ctx, "hub", testChannel)
		}(i)
	}
	close(start)
	wg.Wait()

	first := results[0]
	for i := 0; i < callers; i++ {
		if errs[i] != nil {
			t.Fatalf("caller %d error: %v", i, errs[i])
		}
		if results[i] == nil {
			t.Fatalf("caller %d returned nil", i)
		}
		if first == nil {
			first = results[i]
		}
		if results[i].ID != first.ID || results[i].FromNo != first.FromNo || results[i].ToNo != first.ToNo ||
			results[i].TxnCount != first.TxnCount || results[i].RowCount != first.RowCount {
			t.Fatalf("caller %d batch = %+v, want same as %+v", i, results[i], first)
		}
	}
	if got := mustQueryInt(t, ctx, pool, `SELECT count(*) FROM hs_batch`); got != 1 {
		t.Fatalf("hs_batch rows = %d, want 1", got)
	}
}

// TestNext_ConflictWithUncommittedOpenBatch deterministically exercises the
// unique-violation retry path: an uncommitted open batch becomes visible just
// as Next inserts its own, so Next must re-read and return the existing one.
func TestNext_ConflictWithUncommittedOpenBatch(t *testing.T) {
	pool, ctx := setup(t)
	insertOne(t, ctx, pool, 1, "a")
	c := outbox.New(outbox.Options{Pool: pool})

	manualID := uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f")
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts)
		VALUES ($1, 'hub', $2, 0, 1, 1, 1, 'ready', 0)`, manualID, testChannel); err != nil {
		t.Fatalf("insert manual open batch: %v", err)
	}

	type result struct {
		b   *outbox.Batch
		err error
	}
	done := make(chan result, 1)
	go func() {
		b, err := c.Next(ctx, "hub", testChannel)
		done <- result{b, err}
	}()

	// Let Next pass its initial open-batch check and block on the unique index.
	deadline := time.Now().Add(10 * time.Second)
	for {
		var blocked int64
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_locks WHERE NOT granted`).Scan(&blocked); err != nil {
			t.Fatalf("query pg_locks: %v", err)
		}
		if blocked > 0 {
			break
		}
		if time.Now().After(deadline) {
			_ = tx.Rollback(ctx)
			t.Fatal("Next never blocked on the open batch unique index")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit manual open batch: %v", err)
	}
	select {
	case res := <-done:
		if res.err != nil {
			t.Fatalf("Next error: %v", res.err)
		}
		if res.b == nil || res.b.ID != manualID {
			t.Fatalf("Next = %+v, want existing open batch %s", res.b, manualID)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Next did not return after conflicting open batch committed")
	}
}

// TestFail_AttemptsAndSentinel checks attempts increment, last_error is
// truncated to 1000 chars, status is failed, and after more than MaxAttempts
// Fail returns ErrBatchBlocked.
func TestFail_AttemptsAndSentinel(t *testing.T) {
	pool, ctx := setup(t)
	insertOne(t, ctx, pool, 1, "a")
	c := outbox.New(outbox.Options{Pool: pool, MaxAttempts: 2})

	b, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v)", b, err)
	}
	long := strings.Repeat("x", 1500)
	if err := c.Fail(ctx, b.ID, errors.New(long)); err != nil {
		t.Fatalf("Fail 1: %v", err)
	}
	if got := mustQueryInt(t, ctx, pool, `SELECT attempts FROM hs_batch WHERE batch_id = $1`, b.ID); got != 1 {
		t.Fatalf("attempts after Fail 1 = %d, want 1", got)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_batch WHERE batch_id = $1`, b.ID); got != "failed" {
		t.Fatalf("status after Fail 1 = %q, want failed", got)
	}
	lastErr := mustQueryString(t, ctx, pool, `SELECT last_error FROM hs_batch WHERE batch_id = $1`, b.ID)
	if utf8.RuneCountInString(lastErr) != 1000 || lastErr != strings.Repeat("x", 1000) {
		t.Fatalf("last_error length = %d (runes), want 1000 chars", utf8.RuneCountInString(lastErr))
	}

	// Next returns the failed batch unchanged for retry.
	bAgain, err := c.Next(ctx, "hub", testChannel)
	if err != nil || bAgain == nil {
		t.Fatalf("Next after Fail = (%+v, %v)", bAgain, err)
	}
	if bAgain.ID != b.ID || bAgain.FromNo != b.FromNo || bAgain.ToNo != b.ToNo || bAgain.Status != "failed" || bAgain.Attempts != 1 {
		t.Fatalf("Next after Fail = %+v, want same failed batch attempts=1", bAgain)
	}

	if err := c.Fail(ctx, b.ID, errors.New("second")); err != nil {
		t.Fatalf("Fail 2 (attempts == MaxAttempts): %v", err)
	}
	err = c.Fail(ctx, b.ID, errors.New("third"))
	if err == nil {
		t.Fatal("Fail 3 returned nil, want ErrBatchBlocked")
	}
	if !errors.Is(err, outbox.ErrBatchBlocked) {
		t.Fatalf("Fail 3 error = %v, want ErrBatchBlocked", err)
	}
	if got := mustQueryInt(t, ctx, pool, `SELECT attempts FROM hs_batch WHERE batch_id = $1`, b.ID); got != 3 {
		t.Fatalf("attempts after Fail 3 = %d, want 3", got)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_batch WHERE batch_id = $1`, b.ID); got != "failed" {
		t.Fatalf("status after Fail 3 = %q, want failed", got)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT last_error FROM hs_batch WHERE batch_id = $1`, b.ID); got != "third" {
		t.Fatalf("last_error after Fail 3 = %q, want third", got)
	}

	// Default MaxAttempts is 10: the 11th failure returns ErrBatchBlocked.
	seedTxn(t, ctx, pool, "catalog", 1, 1)
	def := outbox.New(outbox.Options{Pool: pool})
	cb, err := def.Next(ctx, "hub", "catalog")
	if err != nil || cb == nil {
		t.Fatalf("Next default cutter = (%+v, %v)", cb, err)
	}
	for i := 1; i <= 10; i++ {
		if err := def.Fail(ctx, cb.ID, errors.New("retry")); err != nil {
			t.Fatalf("default Fail %d: %v", i, err)
		}
	}
	if err := def.Fail(ctx, cb.ID, errors.New("last")); !errors.Is(err, outbox.ErrBatchBlocked) {
		t.Fatalf("default Fail 11 error = %v, want ErrBatchBlocked", err)
	}
	// nil cause is accepted and leaves last_error empty.
	seedTxn(t, ctx, pool, "stocktake", 1, 1)
	nb, err := def.Next(ctx, "hub", "stocktake")
	if err != nil || nb == nil {
		t.Fatalf("Next stocktake = (%+v, %v)", nb, err)
	}
	if err := def.Fail(ctx, nb.ID, nil); err != nil {
		t.Fatalf("Fail nil cause: %v", err)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT last_error FROM hs_batch WHERE batch_id = $1`, nb.ID); got != "" {
		t.Fatalf("last_error for nil cause = %q, want empty", got)
	}
}

// TestStream_Deterministic_NoMemoryBlowup streams 50,000 rows of about 1 KiB
// each and checks the writer receives them incrementally with heap growth
// under 32 MiB, then verifies a second stream is byte-identical.
func TestStream_Deterministic_NoMemoryBlowup(t *testing.T) {
	pool, ctx := setup(t)
	const total = 50000

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', '1', true)`); err != nil {
		t.Fatalf("set commit_no: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.rows_trading', $1, true)`, strconv.Itoa(total)); err != nil {
		t.Fatalf("set rows: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO hs_txn (channel) VALUES ($1)`, testChannel); err != nil {
		t.Fatalf("insert hs_txn: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
		SELECT $1, 'store-1', 'public.t_ord', 'I',
		       jsonb_build_object('id', g),
		       jsonb_build_object('id', g, 'pad', repeat('p', 1024))
		FROM generate_series(1, $2::int) AS g`, testChannel, total); err != nil {
		t.Fatalf("insert 50k outbox rows: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed: %v", err)
	}

	c := outbox.New(outbox.Options{Pool: pool})
	b, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v)", b, err)
	}
	if b.RowCount != total || b.ToNo != 1 {
		t.Fatalf("batch = %+v, want row_count=%d to_no=1", b, total)
	}

	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)

	received := 0
	var maxGrowth uint64
	w := rowFunc(func(r *wire.Row) error {
		received++
		if r.C != 1 {
			return fmt.Errorf("row %d C = %d, want 1", received, r.C)
		}
		if r.Seq != int64(received) {
			return fmt.Errorf("row %d seq = %d, want %d", received, r.Seq, received)
		}
		if !bytes.Contains(r.Row, []byte(`"pad"`)) {
			return fmt.Errorf("row %d missing pad", received)
		}
		if received == 1000 || received == total/2 {
			runtime.GC()
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			if ms.HeapAlloc > base.HeapAlloc {
				if g := ms.HeapAlloc - base.HeapAlloc; g > maxGrowth {
					maxGrowth = g
				}
			}
		}
		return nil
	})
	n, err := c.Stream(ctx, b, w)
	if err != nil {
		t.Fatalf("Stream 50k: %v", err)
	}
	if n != total || received != total {
		t.Fatalf("Stream returned %d, writer received %d, want %d", n, received, total)
	}
	if maxGrowth > 32<<20 {
		t.Fatalf("heap growth during stream = %d bytes, want <= 32 MiB", maxGrowth)
	}

	// Determinism: a second stream of the same batch yields identical bytes.
	first := hashBatch(t, ctx, c, b)
	second := hashBatch(t, ctx, c, b)
	if first != second {
		t.Fatal("second stream of same batch differed byte for byte")
	}
}

// TestStream_PredicateAndCountRows checks the Routing predicate SQL and args
// are appended after the fixed $1..$3 args for both Stream and CountRows, and
// that predicate, writer and unsupported-cutter errors propagate.
func TestStream_PredicateAndCountRows(t *testing.T) {
	pool, ctx := setup(t)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	for id, v := range []string{"keep", "drop", "keep"} {
		if _, err := tx.Exec(ctx, `INSERT INTO public.t_ord (id, v) VALUES ($1, $2)`, id+1, v); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	c := outbox.New(outbox.Options{
		Pool: pool,
		Routing: func(peer, channel string) (string, []any, error) {
			if peer != "hub" || channel != testChannel {
				t.Errorf("Predicate called with (%q,%q)", peer, channel)
			}
			return "AND o.row_data->>'v' = $4", []any{"keep"}, nil
		},
	})
	b, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v)", b, err)
	}
	if b.RowCount != 3 {
		t.Fatalf("batch row_count = %d, want pre-routing 3", b.RowCount)
	}
	count, err := outbox.CountRows(ctx, c, b)
	if err != nil {
		t.Fatalf("CountRows: %v", err)
	}
	if count != 2 {
		t.Fatalf("CountRows = %d, want 2 after routing", count)
	}
	rows, n := streamRows(t, ctx, c, b)
	if n != 2 || len(rows) != 2 {
		t.Fatalf("Stream after routing = %d rows=%d, want 2", n, len(rows))
	}
	for _, r := range rows {
		if !bytes.Contains(r.Row, []byte(`"keep"`)) {
			t.Fatalf("routed row = %s, want keep", r.Row)
		}
	}

	// Predicate error is wrapped for both Stream and CountRows.
	predErr := errors.New("no route")
	bad := outbox.New(outbox.Options{Pool: pool, Routing: func(string, string) (string, []any, error) {
		return "", nil, predErr
	}})
	if _, err := bad.Stream(ctx, b, rowFunc(func(*wire.Row) error { return nil })); !errors.Is(err, predErr) {
		t.Fatalf("Stream predicate error = %v, want wrapped %v", err, predErr)
	}
	if _, err := outbox.CountRows(ctx, bad, b); !errors.Is(err, predErr) {
		t.Fatalf("CountRows predicate error = %v, want wrapped %v", err, predErr)
	}

	// Writer error is wrapped and aborts the stream.
	writeErr := errors.New("sink full")
	if _, err := c.Stream(ctx, b, rowFunc(func(*wire.Row) error { return writeErr })); !errors.Is(err, writeErr) {
		t.Fatalf("Stream writer error = %v, want wrapped %v", err, writeErr)
	}

	// Nil inputs and unsupported cutter return errors.
	if _, err := c.Stream(ctx, nil, rowFunc(func(*wire.Row) error { return nil })); err == nil {
		t.Fatal("Stream nil batch returned nil error")
	}
	if _, err := c.Stream(ctx, b, nil); err == nil {
		t.Fatal("Stream nil writer returned nil error")
	}
	if _, err := outbox.CountRows(ctx, notACounter{}, b); err == nil {
		t.Fatal("CountRows unsupported cutter returned nil error")
	}
}

type notACounter struct{}

func (notACounter) Next(context.Context, string, string) (*outbox.Batch, error) { return nil, nil }
func (notACounter) Stream(context.Context, *outbox.Batch, wire.RowWriter) (int, error) {
	return 0, nil
}
func (notACounter) MarkSent(context.Context, uuid.UUID) error    { return nil }
func (notACounter) Ack(context.Context, uuid.UUID) error         { return nil }
func (notACounter) Fail(context.Context, uuid.UUID, error) error { return nil }

// TestMarkSent_StatusTransitions checks MarkSent only moves ready/sent/failed
// to sent, keeps attempts, and errors on acked or unknown batches.
func TestMarkSent_StatusTransitions(t *testing.T) {
	pool, ctx := setup(t)
	insertOne(t, ctx, pool, 1, "a")
	c := outbox.New(outbox.Options{Pool: pool})

	b, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v)", b, err)
	}
	if err := c.MarkSent(ctx, b.ID); err != nil {
		t.Fatalf("MarkSent ready->sent: %v", err)
	}
	if err := c.MarkSent(ctx, b.ID); err != nil {
		t.Fatalf("MarkSent sent->sent: %v", err)
	}
	if err := c.Fail(ctx, b.ID, errors.New("boom")); err != nil {
		t.Fatalf("Fail: %v", err)
	}
	if err := c.MarkSent(ctx, b.ID); err != nil {
		t.Fatalf("MarkSent failed->sent: %v", err)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_batch WHERE batch_id = $1`, b.ID); got != "sent" {
		t.Fatalf("status = %q, want sent", got)
	}
	if got := mustQueryInt(t, ctx, pool, `SELECT attempts FROM hs_batch WHERE batch_id = $1`, b.ID); got != 1 {
		t.Fatalf("attempts = %d, want unchanged 1", got)
	}
	if err := c.Ack(ctx, b.ID); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	if err := c.MarkSent(ctx, b.ID); err == nil {
		t.Fatal("MarkSent on acked batch returned nil")
	}
	if err := c.MarkSent(ctx, uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f")); !errors.Is(err, outbox.ErrBatchNotFound) {
		t.Fatalf("MarkSent unknown error = %v, want ErrBatchNotFound", err)
	}
}

// TestFail_Errors checks unknown and acked batches are rejected by Fail.
func TestFail_Errors(t *testing.T) {
	pool, ctx := setup(t)
	insertOne(t, ctx, pool, 1, "a")
	c := outbox.New(outbox.Options{Pool: pool})
	if err := c.Fail(ctx, uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f"), errors.New("x")); !errors.Is(err, outbox.ErrBatchNotFound) {
		t.Fatalf("Fail unknown error = %v, want ErrBatchNotFound", err)
	}
	b, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v)", b, err)
	}
	if err := c.Ack(ctx, b.ID); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	if err := c.Fail(ctx, b.ID, errors.New("late")); err == nil {
		t.Fatal("Fail on acked batch returned nil")
	}
}

// TestNext_MaxRowsBoundary checks exact boundary accumulation: transactions
// of 2,3,4,2 rows with max_rows=5 cut as [2,3], [4], [2].
func TestNext_MaxRowsBoundary(t *testing.T) {
	pool, ctx := setup(t)
	for i, rows := range []int{2, 3, 4, 2} {
		seedTxn(t, ctx, pool, testChannel, int64(i+1), int64(rows))
	}
	mustExec(t, ctx, pool, `INSERT INTO hs_channel (channel, max_rows) VALUES ($1, 5)`, testChannel)
	c := outbox.New(outbox.Options{Pool: pool})

	want := []struct {
		from, to  int64
		txns, row int
	}{
		{0, 2, 2, 5},
		{2, 3, 1, 4},
		{3, 4, 1, 2},
	}
	for i, w := range want {
		b, err := c.Next(ctx, "hub", testChannel)
		if err != nil || b == nil {
			t.Fatalf("Next %d = (%+v, %v)", i, b, err)
		}
		if b.FromNo != w.from || b.ToNo != w.to || b.TxnCount != w.txns || b.RowCount != w.row {
			t.Fatalf("batch %d = %+v, want from=%d to=%d txns=%d rows=%d", i, b, w.from, w.to, w.txns, w.row)
		}
		if err := c.Ack(ctx, b.ID); err != nil {
			t.Fatalf("Ack %d: %v", i, err)
		}
	}
	if b, err := c.Next(ctx, "hub", testChannel); err != nil || b != nil {
		t.Fatalf("Next drained = (%+v, %v), want (nil, nil)", b, err)
	}
}

// TestNext_MaxBytesBoundary checks that a batch stops at the channel's
// max_bytes even when max_rows is far away, always takes the first transaction
// however large, and still drains every row exactly once.
func TestNext_MaxBytesBoundary(t *testing.T) {
	pool, ctx := setup(t)
	big := strings.Repeat("x", 1500)
	for i := 1; i <= 6; i++ {
		insertOne(t, ctx, pool, i, big)
	}
	mustExec(t, ctx, pool, `INSERT INTO hs_channel (channel, max_rows, max_bytes) VALUES ($1, 20000, 4000)`, testChannel)
	c := outbox.New(outbox.Options{Pool: pool})

	var txns []int
	for {
		b, err := c.Next(ctx, "hub", testChannel)
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if b == nil {
			break
		}
		txns = append(txns, b.TxnCount)
		if err := c.Ack(ctx, b.ID); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}
	// ~1.6 KB per row against a 4000 byte cap: two rows fit, the third crosses.
	if len(txns) != 3 || txns[0] != 2 || txns[1] != 2 || txns[2] != 2 {
		t.Fatalf("txn counts per batch = %v, want [2 2 2]", txns)
	}

	// A single transaction larger than max_bytes is still taken whole.
	mustExec(t, ctx, pool, `UPDATE hs_channel SET max_bytes = 1024 WHERE channel = $1`, testChannel)
	insertOne(t, ctx, pool, 7, big)
	b, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b == nil || b.TxnCount != 1 {
		t.Fatalf("oversized txn batch = (%+v, %v), want one txn", b, err)
	}
}

// max_bytes counts the wire size of a row, not its TOAST-compressed size: rows
// that compress to a few hundred bytes still split into batches of their real
// size.
func TestNext_MaxBytesCountsUncompressedSize(t *testing.T) {
	pool, ctx := setup(t)
	big := strings.Repeat("abcdefgh", 2500) // 20 KB of text, compresses to well under 1 KB
	for i := 1; i <= 6; i++ {
		insertOne(t, ctx, pool, i, big)
	}
	mustExec(t, ctx, pool, `INSERT INTO hs_channel (channel, max_rows, max_bytes) VALUES ($1, 20000, 50000)`, testChannel)
	c := outbox.New(outbox.Options{Pool: pool})
	b, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next: %v %v", b, err)
	}
	// 20 KB per row against 50000: two rows fit, the third crosses.
	if b.TxnCount != 2 {
		t.Fatalf("txns in first batch = %d, want 2 (stored size would have allowed all 6)", b.TxnCount)
	}
}

// TestNew_CustomOptions checks injected IDs, Clock and Routing defaults are
// wired into New.
func TestNew_CustomOptions(t *testing.T) {
	pool, ctx := setup(t)
	insertOne(t, ctx, pool, 1, "a")
	fixed := uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f")
	fake := &clock.Fake{T: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	c := outbox.New(outbox.Options{
		Pool:  pool,
		IDs:   func() uuid.UUID { return fixed },
		Clock: fake,
	})
	b, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v)", b, err)
	}
	if b.ID != fixed {
		t.Fatalf("batch id = %s, want injected %s", b.ID, fixed)
	}
	// Default predicate means every row of the channel is included.
	rows, n := streamRows(t, ctx, c, b)
	if n != 1 || len(rows) != 1 {
		t.Fatalf("Stream with default Routing = %d rows=%d, want 1", n, len(rows))
	}
	if got := mustQueryInt(t, ctx, pool, `SELECT count(*) FROM hs_batch WHERE batch_id = $1 AND created_at = $2`, fixed, fake.T); got != 1 {
		t.Fatalf("created_at not from injected Clock (matching=%d)", got)
	}
}

// The single-statement cut must behave like the three reads it replaced:
// nothing to send on an empty channel, the 20000-row default when the channel
// has no hs_channel row, and a fresh batch starting at the acked cursor.
func TestNext_SingleStatementCutEdges(t *testing.T) {
	pool, ctx := setup(t)
	c := outbox.New(outbox.Options{Pool: pool})

	if b, err := c.Next(ctx, "hub", testChannel); err != nil || b != nil {
		t.Fatalf("empty channel: Next = (%+v, %v), want (nil, nil)", b, err)
	}

	// No hs_channel row: default max_rows 20000 takes all three transactions.
	for i, rows := range []int{7000, 7000, 5000} {
		seedTxn(t, ctx, pool, testChannel, int64(i+1), int64(rows))
	}
	b, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b == nil {
		t.Fatalf("default max_rows: Next = (%+v, %v)", b, err)
	}
	if b.FromNo != 0 || b.ToNo != 3 || b.TxnCount != 3 || b.RowCount != 19000 {
		t.Fatalf("default max_rows batch = %+v, want from=0 to=3 txns=3 rows=19000", b)
	}
	if err := c.Ack(ctx, b.ID); err != nil {
		t.Fatal(err)
	}

	// Cursor in the middle: the next batch starts at acked_no 3.
	seedTxn(t, ctx, pool, testChannel, 4, 2)
	b, err = c.Next(ctx, "hub", testChannel)
	if err != nil || b == nil {
		t.Fatalf("after ack: Next = (%+v, %v)", b, err)
	}
	if b.FromNo != 3 || b.ToNo != 4 || b.TxnCount != 1 || b.RowCount != 2 {
		t.Fatalf("after ack batch = %+v, want from=3 to=4 txns=1 rows=2", b)
	}
	if err := c.Ack(ctx, b.ID); err != nil {
		t.Fatal(err)
	}
	if b, err := c.Next(ctx, "hub", testChannel); err != nil || b != nil {
		t.Fatalf("drained after cursor: Next = (%+v, %v), want (nil, nil)", b, err)
	}
}

// The candidate query looks at a small window first and widens it only while
// the window ends before max_rows does; the batch must be the same whatever the
// window, including a limit that falls past the first window and a backlog that
// ends exactly on a window edge.
func TestCutter_WindowedCandidatesGiveTheSameBatch(t *testing.T) {
	for _, tc := range []struct {
		name    string
		txns    int
		maxRows int64
		want    int
	}{
		{"limit_past_first_window", 700, 500, 500},
		{"backlog_ends_on_window_edge", 256, 20000, 256},
		{"backlog_inside_window", 40, 20000, 40},
		{"limit_inside_first_window", 700, 100, 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool, ctx := setup(t)
			mustExec(t, ctx, pool, `INSERT INTO hs_channel (channel, max_rows) VALUES ($1, $2)`, testChannel, tc.maxRows)
			for i := 1; i <= tc.txns; i++ {
				seedTxn(t, ctx, pool, testChannel, int64(i), 1)
			}
			c := outbox.New(outbox.Options{Pool: pool})
			b, err := c.Next(ctx, "hub", testChannel)
			if err != nil || b == nil {
				t.Fatalf("Next = (%+v, %v)", b, err)
			}
			if b.TxnCount != tc.want || b.ToNo != int64(tc.want) || b.FromNo != 0 {
				t.Fatalf("batch from=%d to=%d txns=%d, want 0..%d with %d txns", b.FromNo, b.ToNo, b.TxnCount, tc.want, tc.want)
			}
		})
	}
}
