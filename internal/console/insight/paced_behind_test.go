package insight

import (
	"context"
	"testing"
	"time"

	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
)

// D-037: paced spokes are shown under the Spokes page behind filter and counted
// with it, so the overview banner/tile/worst line must include them too.
func TestD037_PacedSpokesCountWithBehind(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: now}
	rows := []dto.SpokeRow{
		{ID: "paced1", State: dto.StatePaced, LagSeconds: 100},
		{ID: "sync1", State: dto.StateInSync, LagSeconds: 1},
	}
	ins := New(Options{
		Fleet:     &fakeFleet{snap: snapshotFrom(now, 1, rows), rows: rows},
		Clock:     clk,
		Log:       discardLog(),
		LagTarget: 30 * time.Second,
	})
	ov, err := ins.Overview(context.Background(), dto.Range1h)
	if err != nil {
		t.Fatalf("Overview: %v", err)
	}
	if ov.Banner.Behind != 1 || ov.Banner.Level != "warn" || ov.Banner.Title != "No spokes need you" {
		t.Errorf("banner = %+v, want behind 1 warn No spokes need you", ov.Banner)
	}
	if want := "1 is behind the 30s target; the other 1 is in sync."; ov.Banner.Detail != want {
		t.Errorf("banner detail = %q, want %q", ov.Banner.Detail, want)
	}
	if ov.Tiles.Behind != 1 {
		t.Errorf("Tiles.Behind = %d, want 1", ov.Tiles.Behind)
	}
	if ov.Tiles.WorstBehindSpoke != "paced1" || ov.Tiles.WorstBehindSecond != 100 {
		t.Errorf("worst behind = %q/%v, want paced1/100", ov.Tiles.WorstBehindSpoke, ov.Tiles.WorstBehindSecond)
	}
}

// The overview behind trend is built from the in-memory snapshot history, so
// the same grouping rule must apply there.
func TestD037_HistoryBehindCountsIncludePaced(t *testing.T) {
	base := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	m := NewMemory()
	m.Record(dto.FleetSnapshot{
		At:            base,
		ConfigVersion: 1,
		Spokes: []dto.SpokeSample{
			{ID: "paced1", State: dto.StatePaced, LagSeconds: 100},
			{ID: "sync1", State: dto.StateInSync, LagSeconds: 1},
		},
	})
	_, behind := m.Counts(dto.Range1h)
	if len(behind) != 1 || behind[0].V != 1 {
		t.Fatalf("history behind counts = %+v, want one bucket with 1", behind)
	}
}
