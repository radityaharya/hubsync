//go:build integration

package outbox_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/outbox"
	"hubsync/internal/wire"
)

func TestStreamAtomic_SinglePredicateAndPostRoutingCounts(t *testing.T) {
	pool, ctx := setup(t)

	// Txn 1: kept.
	insertOne(t, ctx, pool, 1, "keep")
	// Txn 2: filtered out completely (0 routed rows).
	insertOne(t, ctx, pool, 2, "drop")
	// Txn 3: mixed (1 kept, 1 dropped) -> 1 routed txn, 1 routed row.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO public.t_ord (id, v) VALUES (3, 'keep'), (4, 'drop')`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("insert mixed txn: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit mixed txn: %v", err)
	}

	var routingCalls atomic.Int64
	c := outbox.New(outbox.Options{
		Pool: pool,
		Routing: func(peer, channel string) (string, []any, error) {
			if routingCalls.Add(1) == 1 {
				return "AND o.row_data->>'v' = $4", []any{"keep"}, nil
			}
			// Would mismatch if StreamAtomic evaluated Routing a second time.
			return "AND o.row_data->>'v' = $4", []any{"drop"}, nil
		},
	})
	if !outbox.SupportsStreamAtomic(c) {
		t.Fatal("SupportsStreamAtomic(*cutter) = false, want true")
	}
	if outbox.SupportsStreamAtomic(notACounter{}) {
		t.Fatal("SupportsStreamAtomic(notACounter) = true, want false")
	}
	if outbox.SupportsStreamAtomic(nil) {
		t.Fatal("SupportsStreamAtomic(nil) = true, want false")
	}

	b, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v)", b, err)
	}
	if b.TxnCount != 3 || b.RowCount != 4 {
		t.Fatalf("pre-routing batch counts = %d txns / %d rows, want 3/4", b.TxnCount, b.RowCount)
	}

	var leakedStream func(wire.RowWriter) (int, error)
	var leakedMarkSent func() error
	err = outbox.StreamAtomic(ctx, c, b, func(counts outbox.StreamCounts, markSent func() error, stream func(wire.RowWriter) (int, error)) error {
		leakedMarkSent = markSent
		leakedStream = stream
		if counts.Rows != 2 || counts.Txns != 2 {
			t.Fatalf("StreamCounts = %+v, want Rows=2 Txns=2", counts)
		}
		var rows []wire.Row
		n, serr := stream(rowFunc(func(r *wire.Row) error {
			rows = append(rows, wire.Row{
				C: r.C, Seq: r.Seq, Origin: r.Origin, T: r.T, Op: r.Op,
				PK:  append([]byte(nil), r.PK...),
				Row: append([]byte(nil), r.Row...),
			})
			return nil
		}))
		if serr != nil {
			return serr
		}
		if n != counts.Rows || len(rows) != counts.Rows {
			t.Fatalf("streamed n=%d len=%d, want %d", n, len(rows), counts.Rows)
		}
		for _, r := range rows {
			if !bytes.Contains(r.Row, []byte(`"keep"`)) {
				t.Fatalf("unexpected row: %s", r.Row)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("StreamAtomic: %v", err)
	}
	if got := routingCalls.Load(); got != 1 {
		t.Fatalf("routing predicate called %d times, want 1", got)
	}
	if _, err := leakedStream(rowFunc(func(*wire.Row) error { return nil })); err == nil {
		t.Fatal("calling stream after callback returned should fail")
	}
	if err := leakedMarkSent(); err == nil {
		t.Fatal("calling markSent after callback returned should fail")
	}
}

func TestStreamAtomic_RepeatableReadSnapshotIgnoresConcurrentRouteUpdate(t *testing.T) {
	pool, ctx := setup(t)
	mustExec(t, ctx, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active')`)
	mustExec(t, ctx, pool, `INSERT INTO hs_channel (channel) VALUES ('trading')`)
	mustExec(t, ctx, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.t_ord', 'trading', 'row', ARRAY['id'])`)
	mustExec(t, ctx, pool, `INSERT INTO hs_route (table_name, from_group, to_group, enabled)
		VALUES ('public.t_ord', 'store', 'hub', true)`)
	insertOne(t, ctx, pool, 1, "one")
	insertOne(t, ctx, pool, 2, "two")

	// Predicate reads hs_route directly (same shape as agent pushRouting).
	const routeSQL = `AND EXISTS (
		SELECT 1 FROM hs_route r
		JOIN hs_node self ON self.node_group = r.from_group
		WHERE self.node_id = $4 AND r.table_name = o.table_name AND r.enabled AND r.to_group = 'hub')`
	c := outbox.New(outbox.Options{
		Pool: pool,
		Routing: func(peer, channel string) (string, []any, error) {
			return routeSQL, []any{"store1"}, nil
		},
	})
	b, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v)", b, err)
	}

	err = outbox.StreamAtomic(ctx, c, b, func(counts outbox.StreamCounts, _ func() error, stream func(wire.RowWriter) (int, error)) error {
		if counts.Rows != 2 || counts.Txns != 2 {
			t.Fatalf("StreamCounts = %+v, want Rows=2 Txns=2", counts)
		}
		// Commit a route change on another pooled connection AFTER the count
		// query established the REPEATABLE READ snapshot.
		if _, uerr := pool.Exec(ctx, `UPDATE hs_route SET enabled = false WHERE table_name = 'public.t_ord'`); uerr != nil {
			return uerr
		}
		n, serr := stream(rowFunc(func(*wire.Row) error { return nil }))
		if serr != nil {
			return serr
		}
		if n != counts.Rows {
			t.Fatalf("streamed %d rows after concurrent hs_route disable, want %d from same snapshot", n, counts.Rows)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("StreamAtomic: %v", err)
	}
}

func TestStreamAtomic_EmptyAndErrorsAndPanicRollback(t *testing.T) {
	pool, ctx := setup(t)
	insertOne(t, ctx, pool, 1, "drop")

	c := outbox.New(outbox.Options{
		Pool: pool,
		Routing: func(peer, channel string) (string, []any, error) {
			return "AND false", nil, nil
		},
	})
	b, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v)", b, err)
	}
	err = outbox.StreamAtomic(ctx, c, b, func(counts outbox.StreamCounts, _ func() error, stream func(wire.RowWriter) (int, error)) error {
		if counts.Rows != 0 || counts.Txns != 0 {
			t.Fatalf("empty StreamCounts = %+v, want 0/0", counts)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("StreamAtomic empty: %v", err)
	}

	// Panic inside callback must roll back and re-panic without leaking tx/conn.
	var panicked any
	func() {
		defer func() { panicked = recover() }()
		_ = outbox.StreamAtomic(ctx, c, b, func(counts outbox.StreamCounts, _ func() error, stream func(wire.RowWriter) (int, error)) error {
			panic(http.ErrAbortHandler)
		})
	}()
	if panicked != http.ErrAbortHandler {
		t.Fatalf("recovered panic = %v, want http.ErrAbortHandler", panicked)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		var idleInTx int
		if err := pool.QueryRow(ctx,
			`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state = 'idle in transaction'`).
			Scan(&idleInTx); err != nil {
			t.Fatalf("query pg_stat_activity: %v", err)
		}
		if idleInTx == 0 && pool.Stat().AcquiredConns() == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after panic: idle_in_tx=%d acquired=%d, want 0/0", idleInTx, pool.Stat().AcquiredConns())
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Error cases.
	if err := outbox.StreamAtomic(ctx, notACounter{}, b, func(outbox.StreamCounts, func() error, func(wire.RowWriter) (int, error)) error { return nil }); err == nil {
		t.Fatal("unsupported cutter returned nil error")
	}
	if err := outbox.StreamAtomic(ctx, c, nil, func(outbox.StreamCounts, func() error, func(wire.RowWriter) (int, error)) error { return nil }); err == nil {
		t.Fatal("nil batch returned nil error")
	}
	if err := outbox.StreamAtomic(ctx, c, b, nil); err == nil {
		t.Fatal("nil callback returned nil error")
	}
	predErr := errors.New("boom")
	bad := outbox.New(outbox.Options{
		Pool:    pool,
		Routing: func(string, string) (string, []any, error) { return "", nil, predErr },
	})
	if err := outbox.StreamAtomic(ctx, bad, b, func(outbox.StreamCounts, func() error, func(wire.RowWriter) (int, error)) error { return nil }); !errors.Is(err, predErr) {
		t.Fatalf("predicate error = %v, want wrapped %v", err, predErr)
	}
	err = outbox.StreamAtomic(ctx, c, b, func(counts outbox.StreamCounts, _ func() error, stream func(wire.RowWriter) (int, error)) error {
		_, serr := stream(nil)
		return serr
	})
	if err == nil {
		t.Fatal("stream(nil) returned nil error")
	}
}

func TestStreamAtomic_MarkSentOnMaxConnsOne(t *testing.T) {
	basePool, baseCtx := setup(t)
	insertOne(t, baseCtx, basePool, 1, "keep")

	ctx, cancel := context.WithTimeout(baseCtx, 10*time.Second)
	defer cancel()
	cfg := basePool.Config().Copy()
	cfg.MaxConns = 1
	cfg.MinConns = 0
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("pgxpool.NewWithConfig: %v", err)
	}
	t.Cleanup(pool.Close)

	c := outbox.New(outbox.Options{Pool: pool})
	b, err := c.Next(ctx, "hub", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v)", b, err)
	}
	var leakedMarkSent func() error
	err = outbox.StreamAtomic(ctx, c, b, func(counts outbox.StreamCounts, markSent func() error, stream func(wire.RowWriter) (int, error)) error {
		leakedMarkSent = markSent
		if counts.Rows != 1 {
			t.Fatalf("StreamCounts.Rows = %d, want 1", counts.Rows)
		}
		if merr := markSent(); merr != nil {
			return merr
		}
		n, serr := stream(rowFunc(func(*wire.Row) error { return nil }))
		if serr != nil {
			return serr
		}
		if n != 1 {
			t.Fatalf("streamed %d rows, want 1", n)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("StreamAtomic on MaxConns=1: %v", err)
	}
	if err := leakedMarkSent(); err == nil {
		t.Fatal("calling markSent after callback returned should fail")
	}
	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM hs_batch WHERE batch_id = $1`, b.ID).Scan(&status); err != nil {
		t.Fatalf("read status: %v", err)
	}
	if status != "sent" {
		t.Fatalf("batch status = %q, want sent", status)
	}

	if err := c.Ack(ctx, b.ID); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	err = outbox.StreamAtomic(ctx, c, b, func(_ outbox.StreamCounts, markSent func() error, _ func(wire.RowWriter) (int, error)) error {
		return markSent()
	})
	if err == nil {
		t.Fatal("markSent on acked batch returned nil error, want non-open error")
	}
}
