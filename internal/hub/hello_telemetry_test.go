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
