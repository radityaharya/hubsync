//go:build integration

package store_test

import (
	"testing"
	"time"

	"hubsync/internal/console/store"
)

func TestD027_StoreReadTelemetry_Integration(t *testing.T) {
	pool, ctx := setupStoreDB(t)
	execSQL(t, ctx, pool, `INSERT INTO hs_meta (key, value) VALUES
		('telemetry:store1', '{"at":"2026-12-16T10:11:12Z","uptime_s":90,"db_bytes":4096,"compression":"zstd","rtt_ms":1.5}'),
		('telemetry:store2', '{"at":"2026-12-16T10:11:13Z","uptime_s":10,"memory_bytes":2048}'),
		('telemetry:broken', '{not json')`)

	got, err := store.ReadTelemetry(ctx, pool, "store1")
	if err != nil {
		t.Fatalf("ReadTelemetry store1: %v", err)
	}
	if got.At == nil || !got.At.Equal(time.Date(2026, 12, 16, 10, 11, 12, 0, time.UTC)) {
		t.Fatalf("At = %v", got.At)
	}
	if got.UptimeS == nil || *got.UptimeS != 90 || got.DBBytes == nil || *got.DBBytes != 4096 ||
		got.Compression != "zstd" || got.RTTMs == nil || *got.RTTMs != 1.5 {
		t.Fatalf("store1 telemetry = %+v", got)
	}

	missing, err := store.ReadTelemetry(ctx, pool, "store-nope")
	if err != nil {
		t.Fatalf("ReadTelemetry missing: %v", err)
	}
	if missing.At != nil || missing.UptimeS != nil || missing.DBBytes != nil || missing.Lag != nil {
		t.Fatalf("missing telemetry = %+v, want zero", missing)
	}

	fleet, err := store.ReadFleetTelemetry(ctx, pool)
	if err != nil {
		t.Fatalf("ReadFleetTelemetry: %v", err)
	}
	if len(fleet) != 2 {
		t.Fatalf("fleet telemetry entries = %d, want 2: %+v", len(fleet), fleet)
	}
	if fleet["store1"].UptimeS == nil || *fleet["store1"].UptimeS != 90 {
		t.Errorf("fleet store1 = %+v", fleet["store1"])
	}
	if fleet["store2"].MemoryBytes == nil || *fleet["store2"].MemoryBytes != 2048 {
		t.Errorf("fleet store2 = %+v", fleet["store2"])
	}
}
