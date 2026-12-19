//go:build integration

package outbox_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/db"
	"hubsync/internal/outbox"
	"hubsync/internal/route"
	"hubsync/internal/testutil"
)

// outboxPoolStandardStringsOff reopens the test database through a new pool
// whose connections inherit standard_conforming_strings=off from a
// database-level default.
func outboxPoolStandardStringsOff(t *testing.T, base *pgxpool.Pool) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	var dbName string
	if err := base.QueryRow(ctx, `SELECT current_database()`).Scan(&dbName); err != nil {
		t.Fatalf("current_database: %v", err)
	}
	if _, err := base.Exec(ctx, `ALTER DATABASE `+pgx.Identifier{dbName}.Sanitize()+
		` SET standard_conforming_strings = 'off'`); err != nil {
		t.Fatalf("set database standard_conforming_strings: %v", err)
	}
	pool, err := db.NewPool(ctx, testutil.DSN(t, base), db.PoolOptions{})
	if err != nil {
		t.Fatalf("open off-default pool: %v", err)
	}
	t.Cleanup(pool.Close)
	var setting string
	if err := pool.QueryRow(ctx, `SHOW standard_conforming_strings`).Scan(&setting); err != nil {
		t.Fatalf("show standard_conforming_strings: %v", err)
	}
	if setting != "off" {
		t.Fatalf("standard_conforming_strings = %q, want off on new pool", setting)
	}
	return pool
}

// TestCutter_StandardStringsOffBackslashFilter: route.BuildPredicate embeds
// route-filter string literals. With a session or database default of
// standard_conforming_strings=off, 'S\_01%' parses as 'S_01%' and the LIKE
// underscore becomes a wildcard, silently routing rows the filter excludes.
// Next, CountRows, Stream and Ack must all pin standard_conforming_strings=on
// in their transactions.
func TestCutter_StandardStringsOffBackslashFilter(t *testing.T) {
	base, ctx := setup(t)
	mustExec(t, ctx, base, `INSERT INTO hs_node (node_id, node_group, status) VALUES ('store-1', 'hub', 'active')`)
	insertOne(t, ctx, base, 1, `S_01-keep`)
	insertOne(t, ctx, base, 2, `SX01-drop`)
	insertOne(t, ctx, base, 3, `S\01-drop`)
	pool := outboxPoolStandardStringsOff(t, base)

	rules := []route.Rule{{
		Table:     "public.t_ord",
		FromGroup: "hub",
		ToGroup:   "store",
		Filter:    `o.row_data->>'v' LIKE 'S\_01%'`,
	}}
	pred, nargs, err := route.BuildPredicate(rules, []string{"public.t_ord"}, "store")
	if err != nil || nargs != 1 {
		t.Fatalf("BuildPredicate = (%q, %d, %v), want one arg", pred, nargs, err)
	}
	c := outbox.New(outbox.Options{
		Pool: pool,
		Routing: func(peer, channel string) (string, []any, error) {
			if peer != "store1" || channel != testChannel {
				t.Errorf("Predicate called with (%q, %q)", peer, channel)
			}
			return pred, []any{"store1"}, nil
		},
	})

	b, err := c.Next(ctx, "store1", testChannel)
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v), want batch", b, err)
	}
	count, err := outbox.CountRows(ctx, c, b)
	if err != nil {
		t.Fatalf("CountRows: %v", err)
	}
	if count != 1 {
		t.Fatalf("CountRows = %d, want 1 (backslash escape must stay literal)", count)
	}
	rows, n := streamRows(t, ctx, c, b)
	if n != 1 || len(rows) != 1 {
		t.Fatalf("Stream wrote %d rows, got %d; want only the matching row", n, len(rows))
	}
	if got := string(rows[0].Row); !bytes.Contains(rows[0].Row, []byte("S_01-keep")) {
		t.Fatalf("streamed row = %s, want S_01-keep", got)
	}
	if err := c.Ack(ctx, b.ID); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	if got := mustQueryInt(t, ctx, pool,
		`SELECT acked_no FROM hs_cursor WHERE peer = 'store1' AND channel = $1`, testChannel); got != b.ToNo {
		t.Fatalf("acked_no = %d, want %d", got, b.ToNo)
	}
}
