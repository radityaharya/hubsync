//go:build integration

package insight_test

import (
	"context"
	"strings"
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
	if !ov.FailedBatchesTruncated {
		t.Error("FailedBatchesTruncated = false, want true when more than 1000 failed batches exist")
	}
}

func TestConsoleBounds_OverviewCapSuppressesUncoveredPeer(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	// store-1 owns the oldest failed batch, outside the newest 1000 cap, while
	// the fleet snapshot still reports it as failing. It must not be described
	// as "without a failed batch record" just because the cap dropped its row.
	execSQL(t, pool, `
		INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count,
		                      status, attempts, last_error, created_at)
		SELECT gen_random_uuid(), 'store-' || g, 'trading', 0, 1, 1, 1,
		       'failed', 1, 'apply: postgres 23505 constraint sale_' || g || '_pkey',
		       $1::timestamptz + (g || ' milliseconds')::interval
		FROM generate_series(1, 1001) g`, now)

	clk := &clock.Fake{T: now}
	rows := []dto.SpokeRow{{ID: "store-1", State: dto.StateFailing, LagSeconds: 1}}
	fleet := &fakeFleet{snap: snapshotFrom(now, 1, rows), rows: rows}
	ins := insight.New(insight.Options{Pool: pool, Fleet: fleet, Clock: clk})

	ov, err := ins.Overview(ctx, dto.Range1h)
	if err != nil {
		t.Fatalf("Overview: %v", err)
	}
	if len(ov.Failing) != 1000 {
		t.Fatalf("failing items = %d, want newest 1000 failed batch cap and no uncovered-peer item", len(ov.Failing))
	}
	if !ov.FailedBatchesTruncated {
		t.Error("FailedBatchesTruncated = false, want true when the cap dropped older failed batches")
	}
	for _, item := range ov.Failing {
		if strings.Contains(item.Detail, "without a failed batch record") {
			t.Errorf("capped overview reported uncovered peer item: %+v", item)
		}
	}
}

func TestConsoleBounds_OverviewUncoveredPeerKeptUnderCap(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	execSQL(t, pool, `
		INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count,
		                      status, attempts, last_error, created_at)
		VALUES (gen_random_uuid(), 'store-2', 'trading', 0, 1, 1, 1,
		        'failed', 1, 'apply: postgres 23505 constraint sale_pkey', $1)`,
		now.Add(-time.Minute))

	clk := &clock.Fake{T: now}
	rows := []dto.SpokeRow{{ID: "store-1", State: dto.StateFailing, LagSeconds: 1}}
	fleet := &fakeFleet{snap: snapshotFrom(now, 1, rows), rows: rows}
	ins := insight.New(insight.Options{Pool: pool, Fleet: fleet, Clock: clk})

	ov, err := ins.Overview(ctx, dto.Range1h)
	if err != nil {
		t.Fatalf("Overview: %v", err)
	}
	var uncovered *dto.FailingItem
	for i := range ov.Failing {
		if strings.Contains(ov.Failing[i].Detail, "without a failed batch record") {
			uncovered = &ov.Failing[i]
		}
	}
	if ov.FailedBatchesTruncated {
		t.Error("FailedBatchesTruncated = true under cap, want false")
	}
	if uncovered == nil {
		t.Fatalf("uncovered peer item missing under cap: %+v", ov.Failing)
	}
	if len(uncovered.Spokes) != 1 || uncovered.Spokes[0] != "store-1" {
		t.Errorf("uncovered spokes = %v, want [store-1]", uncovered.Spokes)
	}
}
