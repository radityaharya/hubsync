//go:build integration

package insight_test

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
	"hubsync/internal/console/insight"
	"hubsync/internal/testutil"
)

func TestD027_Insight_PerformanceTelemetry_Integration(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	execSQL(t, pool, `DROP EXTENSION IF EXISTS pg_stat_statements`)
	now := time.Now().UTC().Truncate(24 * time.Hour).Add(12 * time.Hour)
	clk := &clock.Fake{T: now}

	insert := func(node string, payload map[string]any) {
		t.Helper()
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("marshal telemetry %s: %v", node, err)
		}
		execSQL(t, pool, `INSERT INTO hs_meta (key, value) VALUES ($1, $2) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`,
			"telemetry:"+node, string(raw))
	}
	insert("store1", map[string]any{
		"at":                  now.Add(-5 * time.Second).Format(time.RFC3339Nano),
		"capture_mean_ms":     2.0,
		"rtt_ms":              50,
		"retries":             4,
		"timeouts":            2,
		"attempts_total":      200,
		"retries_total":       10,
		"sent_today_rows":     120,
		"received_today_rows": 10,
		"compression":         "zstd",
		"disk_free_bytes":     600,
		"disk_total_bytes":    1000,
	})
	insert("store2", map[string]any{
		"at":               now.Add(-10 * time.Second).Format(time.RFC3339Nano),
		"capture_mean_ms":  4.0,
		"rtt_ms":           80,
		"retries":          1,
		"timeouts":         0,
		"attempts_total":   100,
		"retries_total":    0,
		"sent_today_rows":  80,
		"disk_free_bytes":  200,
		"disk_total_bytes": 1000,
	})
	insert("store-stale", map[string]any{
		"at":               now.Add(-181 * time.Second).Format(time.RFC3339Nano),
		"capture_mean_ms":  1000.0,
		"rtt_ms":           9999,
		"retries":          99,
		"timeouts":         99,
		"sent_today_rows":  999,
		"disk_free_bytes":  1,
		"disk_total_bytes": 1000,
	})

	online := now.Add(-5 * time.Second)
	rows := []dto.SpokeRow{
		{ID: "store1", State: dto.StateInSync, LagSeconds: 1, LastSeen: &online},
		{ID: "store2", State: dto.StateInSync, LagSeconds: 1, LastSeen: &online},
		{ID: "store-stale", State: dto.StateInSync, LagSeconds: 1, LastSeen: &online},
		{ID: "store-missing", State: dto.StateInSync, LagSeconds: 1, LastSeen: &online},
	}
	fleet := &fakeFleet{snap: snapshotFrom(now, 1, rows), rows: rows}
	ins := insight.New(insight.Options{
		Pool:  pool,
		Fleet: fleet,
		Clock: clk,
		Config: insight.SettingsInput{
			ApplyWorkers: 4,
			MaxOutboxAge: 7 * 24 * time.Hour,
		},
		LagTarget: 30 * time.Second,
	})

	perf, err := ins.Performance(ctx, dto.Range1h)
	if err != nil {
		t.Fatalf("Performance: %v", err)
	}
	if perf.Capture.MeanMs == nil || math.Abs(*perf.Capture.MeanMs-3.0) > 1e-9 {
		t.Errorf("Capture.MeanMs = %v, want 3.0 mean of fresh spokes", perf.Capture.MeanMs)
	}
	if len(perf.Capture.Tables) != 0 {
		t.Errorf("Capture.Tables = %+v, want empty", perf.Capture.Tables)
	}
	if len(perf.Network) != 2 {
		t.Fatalf("Network = %+v, want 2 fresh spokes", perf.Network)
	}
	n1, n2 := perf.Network[0], perf.Network[1]
	if n1.Spoke != "store1" || n1.SentTodayRows != 120 || n1.RTTMs == nil || *n1.RTTMs != 50 ||
		n1.Timeouts == nil || *n1.Timeouts != 2 ||
		n1.RetryRate == nil || *n1.RetryRate != 0.05 || n1.Compression != nil {
		t.Errorf("Network[0] = %+v, want store1 filled with retry_rate 0.05 and compression nil", n1)
	}
	if n2.Spoke != "store2" || n2.SentTodayRows != 80 || n2.RTTMs == nil || *n2.RTTMs != 80 ||
		n2.Timeouts == nil || *n2.Timeouts != 0 || n2.RetryRate == nil || *n2.RetryRate != 0 {
		t.Errorf("Network[1] = %+v, want store2 with real zero retry_rate", n2)
	}

	var disk *dto.CapacityItem
	var retention *dto.CapacityItem
	for i := range perf.Capacity {
		switch perf.Capacity[i].Key {
		case "disk":
			disk = &perf.Capacity[i]
		case "retention":
			retention = &perf.Capacity[i]
		}
	}
	if retention == nil {
		t.Errorf("missing retention capacity item: %+v", perf.Capacity)
	}
	if disk == nil {
		t.Fatalf("missing disk capacity item: %+v", perf.Capacity)
	}
	if disk.Label == "" || math.Abs(disk.Ratio-0.6) > 1e-9 || disk.Level != "ok" {
		t.Errorf("disk capacity = %+v, want ratio 0.6 level ok", disk)
	}
	if !strings.Contains(disk.Note, "2") {
		t.Errorf("disk note = %q, want 2 spokes", disk.Note)
	}
	if !strings.Contains(disk.Value, "used of") {
		t.Errorf("disk value = %q, want used of total", disk.Value)
	}
}
