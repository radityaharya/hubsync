//go:build integration

package outbox_test

import (
	"context"
	"strings"
	"testing"

	"hubsync/internal/testutil"
)

// TestOldestRetainedUsesCommitNoIndex pins the plan of the min(commit_no)
// probe that every batch cut, ack and gap check runs: it must be answered by
// index probes (migration 00012), not by scanning every retained partition.
func TestOldestRetainedUsesCommitNoIndex(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")
	if _, err := pool.Exec(ctx, `
		INSERT INTO hs_txn (day, txid, channel, commit_no, row_count)
		SELECT current_date, (g + 1000000)::text::xid8, 'trading', g, 1
		  FROM generate_series(1, 20000) g;
		ANALYZE hs_txn`); err != nil {
		t.Fatalf("seed: %v", err)
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SET enable_seqscan = off`); err != nil {
		t.Fatalf("set: %v", err)
	}
	rows, err := conn.Query(ctx, `EXPLAIN SELECT min(commit_no)::bigint FROM hs_txn WHERE commit_no IS NOT NULL`)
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
	if !strings.Contains(plan.String(), "_commit_no_idx") {
		t.Fatalf("min(commit_no) plan does not use a commit_no index:\n%s", plan.String())
	}
	if strings.Contains(plan.String(), "Seq Scan") {
		t.Fatalf("min(commit_no) plan scans a partition:\n%s", plan.String())
	}
}
