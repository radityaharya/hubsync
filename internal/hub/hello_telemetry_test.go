package hub

import (
	"encoding/json"
	"math"
	"testing"
	"time"

	"hubsync/internal/wire"
)

func i64p(v int64) *int64 { return &v }

func nump(v string) *json.Number {
	n := json.Number(v)
	return &n
}

func TestD027_ValidAgentVersion(t *testing.T) {
	cases := []struct {
		version string
		want    bool
	}{
		{"1.2.3", true},
		{"v0.1.0-rc.1+build_2", true},
		{"a", true},
		{"1234567890123456789012345678901234567890", true}, // 40 chars
		{"", false},
		{"12345678901234567890123456789012345678901", false}, // 41 chars
		{"1.2.3 bad", false},
		{"1.2.3/evil", false},
		{"1.2.3\n", false},
	}
	for _, tc := range cases {
		t.Run(tc.version, func(t *testing.T) {
			if got := validAgentVersion(tc.version); got != tc.want {
				t.Fatalf("validAgentVersion(%q) = %v, want %v", tc.version, got, tc.want)
			}
		})
	}
}

func TestD027_PrepareTelemetryReport_Lag(t *testing.T) {
	at := time.Date(2026, 12, 16, 10, 11, 12, 0, time.UTC)

	t.Run("telemetry and lag stored together", func(t *testing.T) {
		payload, ok := prepareTelemetryReport(&wire.Telemetry{UptimeS: i64p(90)}, map[string]wire.LagInfo{
			"trading": {PendingTxns: 2, OldestAgeS: 30},
		}, at)
		if !ok {
			t.Fatal("valid report rejected")
		}
		var got struct {
			UptimeS int64 `json:"uptime_s"`
			Lag     map[string]struct {
				PendingTxns int64 `json:"pending_txns"`
				OldestAgeS  int64 `json:"oldest_age_s"`
			} `json:"lag"`
			At string `json:"at"`
		}
		if err := json.Unmarshal([]byte(payload), &got); err != nil {
			t.Fatalf("decode payload: %v (%s)", err, payload)
		}
		if got.UptimeS != 90 || got.Lag["trading"].PendingTxns != 2 || got.Lag["trading"].OldestAgeS != 30 || got.At == "" {
			t.Fatalf("stored report = %s", payload)
		}
	})

	t.Run("lag only without telemetry", func(t *testing.T) {
		payload, ok := prepareTelemetryReport(nil, map[string]wire.LagInfo{
			"trading": {PendingTxns: 1, OldestAgeS: 5},
		}, at)
		if !ok {
			t.Fatal("lag-only report rejected")
		}
		var got map[string]json.RawMessage
		if err := json.Unmarshal([]byte(payload), &got); err != nil {
			t.Fatalf("decode payload: %v", err)
		}
		if string(got["lag"]) == "" || string(got["at"]) == "" {
			t.Fatalf("lag-only report = %s", payload)
		}
		if _, ok := got["uptime_s"]; ok {
			t.Fatalf("lag-only report has gauges: %s", payload)
		}
	})

	t.Run("invalid lag entries dropped", func(t *testing.T) {
		payload, ok := prepareTelemetryReport(&wire.Telemetry{UptimeS: i64p(10)}, map[string]wire.LagInfo{
			"bad":     {PendingTxns: -1, OldestAgeS: 2},
			"trading": {PendingTxns: 3, OldestAgeS: 4},
		}, at)
		if !ok {
			t.Fatal("report with one valid lag entry rejected")
		}
		var got struct {
			Lag map[string]json.RawMessage `json:"lag"`
		}
		if err := json.Unmarshal([]byte(payload), &got); err != nil {
			t.Fatalf("decode payload: %v", err)
		}
		if _, has := got.Lag["bad"]; has {
			t.Fatalf("negative lag entry stored: %s", payload)
		}
		if _, has := got.Lag["trading"]; !has {
			t.Fatalf("valid lag entry missing: %s", payload)
		}
	})

	t.Run("nil telemetry and no valid lag rejected", func(t *testing.T) {
		if payload, ok := prepareTelemetryReport(nil, nil, at); ok || payload != "" {
			t.Fatalf("empty report accepted: %q", payload)
		}
		if payload, ok := prepareTelemetryReport(nil, map[string]wire.LagInfo{
			"bad": {PendingTxns: -1},
		}, at); ok || payload != "" {
			t.Fatalf("invalid lag-only report accepted: %q", payload)
		}
	})
}

func TestD027_PrepareTelemetry(t *testing.T) {
	at := time.Date(2026, 12, 16, 10, 11, 12, 123456789, time.UTC)

	t.Run("valid adds hub time without changing values", func(t *testing.T) {
		payload, ok := prepareTelemetry(&wire.Telemetry{
			UptimeS:       i64p(90),
			DBBytes:       i64p(4096),
			CaptureMeanMs: nump("1.25"),
			Compression:   "zstd",
		}, at)
		if !ok {
			t.Fatal("valid telemetry rejected")
		}
		var got map[string]json.RawMessage
		if err := json.Unmarshal([]byte(payload), &got); err != nil {
			t.Fatalf("decode stored payload: %v (%s)", err, payload)
		}
		if string(got["uptime_s"]) != "90" || string(got["db_bytes"]) != "4096" ||
			string(got["capture_mean_ms"]) != "1.25" || string(got["compression"]) != `"zstd"` {
			t.Fatalf("stored telemetry = %s", payload)
		}
		var atStr string
		if err := json.Unmarshal(got["at"], &atStr); err != nil {
			t.Fatalf("decode at: %v", err)
		}
		parsed, err := time.Parse(time.RFC3339Nano, atStr)
		if err != nil {
			t.Fatalf("parse at %q: %v", atStr, err)
		}
		if !parsed.Equal(at) {
			t.Errorf("at = %v, want %v", parsed, at)
		}
	})

	cases := []struct {
		name string
		tel  *wire.Telemetry
	}{
		{"nil", nil},
		{"negative", &wire.Telemetry{UptimeS: i64p(-1)}},
		{"negative float", &wire.Telemetry{RTTMs: nump("-0.5")}},
		{"too large int", &wire.Telemetry{DBBytes: i64p(math.MaxInt64)}},
		{"too large float", &wire.Telemetry{CaptureMeanMs: nump("1e300")}},
		{"bad number", &wire.Telemetry{CaptureMeanMs: nump("abc")}},
		{"bad compression", &wire.Telemetry{Compression: "lz4"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if payload, ok := prepareTelemetry(tc.tel, at); ok || payload != "" {
				t.Fatalf("garbage telemetry accepted: %q", payload)
			}
		})
	}
}
