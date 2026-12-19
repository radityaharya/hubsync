//go:build integration

package outbox_test

import (
	"context"
	"os"
	"strings"
	"testing"

	"hubsync/internal/testutil"
)

// TestOldestRetainedProbesIndexPerChannel pins the oldest-retained lookup that
// every batch cut, ack and gap check runs. The global min(commit_no) used to
// scan every retained partition; it must now probe (channel, commit_no) once
// per channel, return the same
// value as a plain min().
func TestOldestRetainedProbesIndexPerChannel(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")
	if _, err := pool.Exec(ctx, `
		INSERT INTO hs_channel (channel) VALUES ('trading'), ('stock'), ('empty_ch')
		ON CONFLICT DO NOTHING;
		INSERT INTO hs_txn (day, txid, channel, commit_no, row_count)
		SELECT current_date, (g + 1000000)::text::xid8,
		       CASE WHEN g % 2 = 0 THEN 'trading' ELSE 'stock' END,
		       g, 1
		  FROM generate_series(1, 20000) g;
		INSERT INTO hs_txn (day, txid, channel, commit_no, row_count)
		VALUES (current_date, 9000001::text::xid8, 'empty_ch', 30000, 1);
		ANALYZE hs_txn`); err != nil {
		t.Fatalf("seed: %v", err)
	}

	raw, err := os.ReadFile("../../sql/outbox_delivery_gap.sql")
	if err != nil {
		t.Fatalf("read sql: %v", err)
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer conn.Release()

	var got, want int64
	if err := conn.QueryRow(ctx, string(raw), "peer1", "trading").Scan(new(int64), new(bool), &got, new(bool), new(int64)); err != nil {
		t.Fatalf("run gap query: %v", err)
	}
	if err := conn.QueryRow(ctx, `SELECT min(commit_no) FROM hs_txn WHERE commit_no IS NOT NULL`).Scan(&want); err != nil {
		t.Fatalf("plain min: %v", err)
	}
	if got != want {
		t.Fatalf("oldest retained = %d, plain min = %d", got, want)
	}

	rows, err := conn.Query(ctx, "EXPLAIN "+string(raw), "peer1", "trading")
	if err != nil {
		t.Fatalf("explain: %v", err)
	}
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scan: %v", err)
		}
		plan.WriteString(line + "\n")
	}
	if strings.Contains(plan.String(), "Seq Scan on hs_txn") {
		t.Fatalf("oldest-retained lookup scans an hs_txn partition:\n%s", plan.String())
	}
}
