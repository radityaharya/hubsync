package store

import (
	"testing"
	"time"
)

func TestD027_StoreDecodeTelemetry(t *testing.T) {
	raw := []byte(`{"at":"2026-12-16T10:11:12.5Z","uptime_s":90,"disk_free_bytes":100,"disk_total_bytes":200,` +
		`"db_bytes":300,"outbox_rows":4,"outbox_oldest_age_s":5,"capture_mean_ms":1.5,` +
		`"memory_bytes":6,"goroutines":7,"oldest_open_txn_age_s":8,` +
		`"compression":"gzip","rtt_ms":2.5,"retries":9,"timeouts":10,"sent_today_rows":11,` +
		`"received_today_rows":12,"backlog_rows":13,"backlog_txns":14,` +
		`"lag":{"trading":{"pending_txns":2,"oldest_age_s":30}}}`)
	got, err := decodeTelemetry(raw)
	if err != nil {
		t.Fatalf("decodeTelemetry: %v", err)
	}
	wantAt := time.Date(2026, 12, 16, 10, 11, 12, 500000000, time.UTC)
	if got.At == nil || !got.At.Equal(wantAt) {
		t.Fatalf("At = %v, want %v", got.At, wantAt)
	}
	if got.UptimeS == nil || *got.UptimeS != 90 || got.DiskFreeBytes == nil || *got.DiskFreeBytes != 100 ||
		got.DiskTotalBytes == nil || *got.DiskTotalBytes != 200 || got.DBBytes == nil || *got.DBBytes != 300 ||
		got.OutboxRows == nil || *got.OutboxRows != 4 || got.OutboxOldestAgeS == nil || *got.OutboxOldestAgeS != 5 ||
		got.CaptureMeanMs == nil || *got.CaptureMeanMs != 1.5 ||
		got.MemoryBytes == nil || *got.MemoryBytes != 6 || got.Goroutines == nil || *got.Goroutines != 7 ||
		got.OldestOpenTxnAgeS == nil || *got.OldestOpenTxnAgeS != 8 || got.Compression != "gzip" ||
		got.RTTMs == nil || *got.RTTMs != 2.5 || got.Retries == nil || *got.Retries != 9 ||
		got.Timeouts == nil || *got.Timeouts != 10 || got.SentTodayRows == nil || *got.SentTodayRows != 11 ||
		got.ReceivedTodayRows == nil || *got.ReceivedTodayRows != 12 ||
		got.BacklogRows == nil || *got.BacklogRows != 13 || got.BacklogTxns == nil || *got.BacklogTxns != 14 {
		t.Fatalf("decoded telemetry mismatch: %+v", got)
	}
	lag, ok := got.Lag["trading"]
	if !ok || lag.PendingTxns != 2 || lag.OldestAgeS != 30 {
		t.Fatalf("decoded telemetry lag = %+v, want trading 2/30", got.Lag)
	}

	if _, err := decodeTelemetry([]byte(`{"uptime_s":`)); err == nil {
		t.Fatal("malformed telemetry decoded without error")
	}
}

func TestD027_TelemetryFresh(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	staleAfter := 3 * time.Minute
	cases := []struct {
		name string
		at   *time.Time
		want bool
	}{
		{"absent", nil, false},
		{"fresh", ptrTime(now.Add(-5 * time.Second)), true},
		{"at threshold is fresh", ptrTime(now.Add(-staleAfter)), true},
		{"older than threshold is stale", ptrTime(now.Add(-staleAfter - time.Second)), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := (Telemetry{At: tc.at}).Fresh(now, staleAfter)
			if got != tc.want {
				t.Fatalf("Fresh = %v, want %v", got, tc.want)
			}
		})
	}
}

func ptrTime(t time.Time) *time.Time { return &t }
