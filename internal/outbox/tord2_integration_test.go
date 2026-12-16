//go:build integration

package outbox_test

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/outbox"
	"hubsync/internal/testutil"
)

func tord2Connect(t *testing.T, ctx context.Context, dsn string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

// tord2Xid reads the transaction's xid after it has performed its first write.
func tord2Xid(t *testing.T, ctx context.Context, tx pgx.Tx) uint64 {
	t.Helper()
	var raw string
	if err := tx.QueryRow(ctx, `SELECT pg_current_xact_id()::text`).Scan(&raw); err != nil {
		t.Fatalf("read current xact id: %v", err)
	}
	n, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		t.Fatalf("parse xid %q: %v", raw, err)
	}
	return n
}

// tord2RowField extracts a field from a streamed row_data JSON document as
// text, keeping numbers as text (never decoding into float64).
func tord2RowField(t *testing.T, raw []byte, key string) string {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("decode row_data %s: %v", raw, err)
	}
	v, ok := fields[key]
	if !ok {
		t.Fatalf("row_data %s is missing %q", raw, key)
	}
	var s string
	if err := json.Unmarshal(v, &s); err == nil {
		return s
	}
	return strings.TrimSpace(string(v))
}

// TestTORD2_LowerXidCommitDeliveredAfterHigherXid reproduces the section 5
// transaction-id window example on a captured table in row mode:
//
//	T_a takes xid A first (writes row Y), T_c takes xid C while open, T_b
//	(higher xid B) sets X=5 and commits, then T_a sets X=7 and commits while
//	T_c is still open.
//
// The commit ticket must number T_b before T_a, the cut must stream and
// deliver T_b's transaction before T_a's, nothing may be skipped while T_c is
// open, and T_c must be delivered after it commits.
func TestTORD2_LowerXidCommitDeliveredAfterHigherXid(t *testing.T) {
	pool, ctx := setup(t)

	// X exists before the scenario; clear its capture history so the scenario
	// starts from an empty cursor.
	mustExec(t, ctx, pool, `INSERT INTO public.t_ord (id, v) VALUES (1, '0')`)
	mustExec(t, ctx, pool, `DELETE FROM hs_outbox`)
	mustExec(t, ctx, pool, `DELETE FROM hs_txn`)

	dsn := testutil.DSN(t, pool)
	connA := tord2Connect(t, ctx, dsn)
	connC := tord2Connect(t, ctx, dsn)
	connB := tord2Connect(t, ctx, dsn)

	txA, err := connA.Begin(ctx)
	if err != nil {
		t.Fatalf("begin T_a: %v", err)
	}
	defer func() { _ = txA.Rollback(ctx) }()
	// T_a takes its xid first by writing row Y.
	if _, err := txA.Exec(ctx, `INSERT INTO public.t_ord (id, v) VALUES (2, 'y')`); err != nil {
		t.Fatalf("T_a insert Y: %v", err)
	}
	xidA := tord2Xid(t, ctx, txA)

	txC, err := connC.Begin(ctx)
	if err != nil {
		t.Fatalf("begin T_c: %v", err)
	}
	defer func() { _ = txC.Rollback(ctx) }()
	if _, err := txC.Exec(ctx, `INSERT INTO public.t_ord (id, v) VALUES (3, 'tc')`); err != nil {
		t.Fatalf("T_c insert: %v", err)
	}
	xidC := tord2Xid(t, ctx, txC)

	txB, err := connB.Begin(ctx)
	if err != nil {
		t.Fatalf("begin T_b: %v", err)
	}
	defer func() { _ = txB.Rollback(ctx) }()
	if _, err := txB.Exec(ctx, `UPDATE public.t_ord SET v = '5' WHERE id = 1`); err != nil {
		t.Fatalf("T_b update X: %v", err)
	}
	xidB := tord2Xid(t, ctx, txB)
	if xidA >= xidC || xidC >= xidB {
		t.Fatalf("xids T_a=%d T_c=%d T_b=%d, want T_a < T_c < T_b", xidA, xidC, xidB)
	}
	if err := txB.Commit(ctx); err != nil {
		t.Fatalf("commit T_b: %v", err)
	}

	// T_a now sets X=7 and commits while T_c is still open.
	if _, err := txA.Exec(ctx, `UPDATE public.t_ord SET v = '7' WHERE id = 1`); err != nil {
		t.Fatalf("T_a update X: %v", err)
	}
	if err := txA.Commit(ctx); err != nil {
		t.Fatalf("commit T_a: %v", err)
	}

	commitNo := func(xid uint64) int64 {
		return mustQueryInt(t, ctx, pool,
			`SELECT commit_no FROM hs_txn WHERE channel = $1 AND txid::text = $2`,
			testChannel, strconv.FormatUint(xid, 10))
	}
	commitB := commitNo(xidB)
	commitA := commitNo(xidA)
	if commitB <= 0 || commitA <= 0 || commitB >= commitA {
		t.Fatalf("commit numbers T_b=%d T_a=%d, want 0 < T_b < T_a", commitB, commitA)
	}
	if n := mustQueryInt(t, ctx, pool,
		`SELECT count(*) FROM hs_txn WHERE channel = $1 AND txid::text = $2`,
		testChannel, strconv.FormatUint(xidC, 10)); n != 0 {
		t.Fatalf("open T_c has %d visible hs_txn rows, want 0", n)
	}

	c := outbox.New(outbox.Options{Pool: pool})
	b1, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b1 == nil {
		t.Fatalf("Next (T_b and T_a committed, T_c open) = (%+v, %v), want batch", b1, err)
	}
	if b1.FromNo != 0 || b1.ToNo != commitA || b1.TxnCount != 2 || b1.RowCount != 3 {
		t.Fatalf("batch1 = %+v, want from=0 to=%d txn_count=2 row_count=3", b1, commitA)
	}
	rows1, n1 := streamRows(t, ctx, c, b1)
	if n1 != 3 || len(rows1) != 3 {
		t.Fatalf("stream1 count = %d rows=%d, want 3", n1, len(rows1))
	}

	seenA, seenB := false, false
	var xValues []string
	for i, r := range rows1 {
		if i > 0 && r.C < rows1[i-1].C {
			t.Fatalf("stream1 row %d C=%d decreases after C=%d", i, r.C, rows1[i-1].C)
		}
		switch r.C {
		case commitB:
			if seenA {
				t.Fatalf("T_b row (C=%d) streamed after T_a row (C=%d)", commitB, commitA)
			}
			seenB = true
		case commitA:
			seenA = true
		default:
			t.Fatalf("stream1 row C=%d, want T_b=%d or T_a=%d", r.C, commitB, commitA)
		}
		if tord2RowField(t, r.Row, "id") == "1" {
			if r.Op != "U" {
				t.Fatalf("X row op = %q, want U", r.Op)
			}
			xValues = append(xValues, tord2RowField(t, r.Row, "v"))
		}
	}
	if !seenB || !seenA {
		t.Fatalf("stream1 missing transactions: seen T_b=%v T_a=%v", seenB, seenA)
	}
	if len(xValues) != 2 || xValues[0] != "5" || xValues[1] != "7" {
		t.Fatalf("X values delivered in order = %v, want [5 7] (T_b before T_a)", xValues)
	}
	if err := c.Ack(ctx, b1.ID); err != nil {
		t.Fatalf("Ack batch1: %v", err)
	}

	// Nothing is deliverable while T_c stays open; T_a's number is not held
	// back and the cursor has advanced past T_a.
	if b, err := c.Next(ctx, "hub", testChannel); err != nil || b != nil {
		t.Fatalf("Next while T_c open = (%+v, %v), want (nil, nil)", b, err)
	}
	if cur := mustQueryInt(t, ctx, pool,
		`SELECT acked_no FROM hs_cursor WHERE peer = 'hub' AND channel = $1`, testChannel); cur != commitA {
		t.Fatalf("cursor acked_no = %d, want %d after T_b and T_a", cur, commitA)
	}

	if err := txC.Commit(ctx); err != nil {
		t.Fatalf("commit T_c: %v", err)
	}
	commitC := commitNo(xidC)
	if commitC <= commitA {
		t.Fatalf("commit number T_c=%d, want > T_a=%d", commitC, commitA)
	}
	b2, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b2 == nil {
		t.Fatalf("Next after T_c commit = (%+v, %v), want batch", b2, err)
	}
	if b2.FromNo != commitA || b2.ToNo != commitC || b2.TxnCount != 1 || b2.RowCount != 1 {
		t.Fatalf("batch2 = %+v, want from=%d to=%d txn_count=1 row_count=1", b2, commitA, commitC)
	}
	rows2, n2 := streamRows(t, ctx, c, b2)
	if n2 != 1 || len(rows2) != 1 {
		t.Fatalf("stream2 count = %d rows=%d, want 1", n2, len(rows2))
	}
	if rows2[0].C != commitC || rows2[0].Op != "I" ||
		tord2RowField(t, rows2[0].Row, "id") != "3" ||
		tord2RowField(t, rows2[0].Row, "v") != "tc" {
		t.Fatalf("stream2 row = %+v, want T_c insert id=3 v=tc at C=%d", rows2[0], commitC)
	}
	if err := c.Ack(ctx, b2.ID); err != nil {
		t.Fatalf("Ack batch2: %v", err)
	}
	if b, err := c.Next(ctx, "hub", testChannel); err != nil || b != nil {
		t.Fatalf("Next after draining T_c = (%+v, %v), want (nil, nil)", b, err)
	}
}
