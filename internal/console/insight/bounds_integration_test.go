//go:build integration

package insight_test

import (
	"context"
	"testing"
	"time"

	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
	"hubsync/internal/console/insight"
	"hubsync/internal/testutil"
)

func TestConsoleBounds_OverviewFailedBatchesLimited(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	// Distinct error texts make one failing item per row, so the cap is visible
	// in the Overview answer.
	execSQL(t, pool, `
		INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count,
		                      status, attempts, last_error, created_at)
		SELECT gen_random_uuid(), 'store-' || g, 'trading', 0, 1, 1, 1,
		       'failed', 1, 'apply: postgres 23505 constraint sale_' || g || '_pkey',
		       $1::timestamptz + (g || ' milliseconds')::interval
		FROM generate_series(1, 1001) g`, now)

	clk := &clock.Fake{T: now}
	rows := []dto.SpokeRow{}
	fleet := &fakeFleet{snap: snapshotFrom(now, 1, rows), rows: rows}
	ins := insight.New(insight.Options{Pool: pool, Fleet: fleet, Clock: clk})

	ov, err := ins.Overview(ctx, dto.Range1h)
	if err != nil {
		t.Fatalf("Overview: %v", err)
	}
	if len(ov.Failing) != 1000 {
		t.Fatalf("failing items = %d, want newest 1000 failed batch cap", len(ov.Failing))
	}
}
