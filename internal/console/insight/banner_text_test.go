package insight

import (
	"context"
	"testing"
	"time"

	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
)

func TestInsight_BannerTextOmitsZeroAndPluralises(t *testing.T) {
	tests := []struct {
		name  string
		c     stateCounts
		title string
	}{
		{"one failing only", stateCounts{failing: 1, inSync: 3}, "1 spoke needs you: 1 can't apply changes."},
		{"two failing only", stateCounts{failing: 2}, "2 spokes need you: 2 can't apply changes."},
		{"schema only", stateCounts{schemaBehind: 1}, "1 spoke needs you: 1 is missing a schema migration."},
		{"both", stateCounts{failing: 4, schemaBehind: 2}, "6 spokes need you: 4 can't apply changes, 2 are missing a schema migration."},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := buildBanner(tc.c, 10, 30*time.Second)
			if got.Title != tc.title {
				t.Errorf("title = %q, want %q", got.Title, tc.title)
			}
		})
	}
}

func TestInsight_FailingItemDetailPluralises(t *testing.T) {
	for _, tc := range []struct {
		got, want string
	}{
		{offlineDetail(1), "1 spoke has not contacted the hub in over 60s."},
		{offlineDetail(3), "3 spokes have not contacted the hub in over 60s."},
		{blockedDetail(1), "1 spoke is blocked from syncing."},
		{blockedDetail(2), "2 spokes are blocked from syncing."},
	} {
		if tc.got != tc.want {
			t.Errorf("detail = %q, want %q", tc.got, tc.want)
		}
	}
}

// The "behind target" tile counts only spokes in the behind/paced states, so
// its "worst" line must come from those spokes too. A failing spoke with a huge
// lag is reported by the failing tile, not as the worst of zero behind spokes.
func TestInsight_WorstBehindIgnoresFailingSpokes(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: now}
	rows := []dto.SpokeRow{
		{ID: "failing1", State: dto.StateFailing, LagSeconds: 621},
		{ID: "ok1", State: dto.StateInSync, LagSeconds: 1},
	}
	ins := New(Options{Fleet: &fakeFleet{snap: snapshotFrom(now, 1, rows), rows: rows}, Clock: clk, Log: discardLog(), LagTarget: 30 * time.Second})
	ov, err := ins.Overview(context.Background(), dto.Range1h)
	if err != nil {
		t.Fatal(err)
	}
	if ov.Tiles.Behind != 0 || ov.Tiles.WorstBehindSpoke != "" || ov.Tiles.WorstBehindSecond != 0 {
		t.Errorf("behind=%d worst=%q/%v, want 0 and no worst spoke", ov.Tiles.Behind, ov.Tiles.WorstBehindSpoke, ov.Tiles.WorstBehindSecond)
	}
	rows = append(rows, dto.SpokeRow{ID: "behind1", State: dto.StateBehind, LagSeconds: 95})
	ins = New(Options{Fleet: &fakeFleet{snap: snapshotFrom(now, 1, rows), rows: rows}, Clock: clk, Log: discardLog(), LagTarget: 30 * time.Second})
	ov, err = ins.Overview(context.Background(), dto.Range1h)
	if err != nil {
		t.Fatal(err)
	}
	if ov.Tiles.WorstBehindSpoke != "behind1" || ov.Tiles.WorstBehindSecond != 95 {
		t.Errorf("worst = %q/%v, want behind1/95", ov.Tiles.WorstBehindSpoke, ov.Tiles.WorstBehindSecond)
	}
}
