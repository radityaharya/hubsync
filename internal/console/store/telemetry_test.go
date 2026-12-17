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

func TestD037_StoreDecodeObservabilityFields(t *testing.T) {
	raw := []byte(`{"at":"2026-12-16T10:11:12Z","push_mean_ms":12.5,"pull_mean_ms":3,"apply_mean_ms":41.25,` +
		`"attempts_total":200,"retries_total":10,"paced_seconds":7.5,"clock_offset_ms":-2500}`)
	got, err := decodeTelemetry(raw)
	if err != nil {
		t.Fatalf("decodeTelemetry: %v", err)
	}
	if got.PushMeanMs == nil || *got.PushMeanMs != 12.5 || got.PullMeanMs == nil || *got.PullMeanMs != 3 ||
		got.ApplyMeanMs == nil || *got.ApplyMeanMs != 41.25 || got.AttemptsTotal == nil || *got.AttemptsTotal != 200 ||
		got.RetriesTotal == nil || *got.RetriesTotal != 10 || got.PacedSeconds == nil || *got.PacedSeconds != 7.5 ||
		got.ClockOffsetMs == nil || *got.ClockOffsetMs != -2500 {
		t.Fatalf("decoded = %+v", got)
	}
	old, err := decodeTelemetry([]byte(`{"at":"2026-12-16T10:11:12Z","uptime_s":1}`))
	if err != nil {
		t.Fatalf("decode old: %v", err)
	}
	if old.PushMeanMs != nil || old.AttemptsTotal != nil || old.PacedSeconds != nil || old.ClockOffsetMs != nil {
		t.Fatalf("old report has new fields: %+v", old)
	}
}

func TestD037_RetryRate(t *testing.T) {
	i := func(v int64) *int64 { return &v }
	cases := []struct {
		name              string
		attempts, retries *int64
		want              *float64
	}{
		{"unknown attempts", nil, i(1), nil},
		{"unknown retries", i(10), nil, nil},
		{"no attempts yet", i(0), i(0), nil},
		{"rate", i(200), i(10), ptrFloat(0.05)},
		{"clamped", i(2), i(5), ptrFloat(1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := retryRate(tc.attempts, tc.retries)
			if (got == nil) != (tc.want == nil) || (got != nil && *got != *tc.want) {
				t.Fatalf("retryRate = %v, want %v", got, tc.want)
			}
		})
	}
}

func ptrFloat(v float64) *float64 { return &v }

func TestD037_SanitizePushErrorDisplay(t *testing.T) {
	rec := pushErrorRecord{Code: "apply_failed", Message: "line1\napply: 23514"}
	if got := pushErrorDetail(&rec); got != "hub rejected push (apply_failed): line1 apply: 23514" {
		t.Fatalf("detail = %q", got)
	}
}
