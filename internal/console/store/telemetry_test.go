package store

import (
	"testing"
	"time"
)

func TestD027_StoreDecodeTelemetry(t *testing.T) {
	raw := []byte(`{"at":"2026-12-16T10:11:12.5Z","uptime_s":90,"disk_free_bytes":100,"disk_total_bytes":200,` +
		`"db_bytes":300,"outbox_rows":4,"outbox_oldest_age_s":5,"capture_p99_ms":1.5,` +
		`"capture_p50_ms":0.25,"memory_bytes":6,"goroutines":7,"oldest_open_txn_age_s":8,` +
		`"compression":"gzip","rtt_ms":2.5,"retries":9,"timeouts":10,"sent_today_rows":11,` +
		`"received_today_rows":12,"backlog_rows":13,"backlog_txns":14}`)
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
		got.CaptureP99Ms == nil || *got.CaptureP99Ms != 1.5 || got.CaptureP50Ms == nil || *got.CaptureP50Ms != 0.25 ||
		got.MemoryBytes == nil || *got.MemoryBytes != 6 || got.Goroutines == nil || *got.Goroutines != 7 ||
		got.OldestOpenTxnAgeS == nil || *got.OldestOpenTxnAgeS != 8 || got.Compression != "gzip" ||
		got.RTTMs == nil || *got.RTTMs != 2.5 || got.Retries == nil || *got.Retries != 9 ||
		got.Timeouts == nil || *got.Timeouts != 10 || got.SentTodayRows == nil || *got.SentTodayRows != 11 ||
		got.ReceivedTodayRows == nil || *got.ReceivedTodayRows != 12 ||
		got.BacklogRows == nil || *got.BacklogRows != 13 || got.BacklogTxns == nil || *got.BacklogTxns != 14 {
		t.Fatalf("decoded telemetry mismatch: %+v", got)
	}

	if _, err := decodeTelemetry([]byte(`{"uptime_s":`)); err == nil {
		t.Fatal("malformed telemetry decoded without error")
	}
}
