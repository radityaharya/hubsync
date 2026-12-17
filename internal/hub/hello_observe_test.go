package hub

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"hubsync/internal/wire"
)

func TestD037_DropInvalidCallFields(t *testing.T) {
	neg := nump("-1")
	huge := nump("1e300")
	cases := []struct {
		name string
		tel  wire.Telemetry
		keep func(*wire.Telemetry) bool // true when the field survived
		want bool
	}{
		{"push ok", wire.Telemetry{PushMeanMs: nump("12.5")}, func(t *wire.Telemetry) bool { return t.PushMeanMs != nil }, true},
		{"push negative", wire.Telemetry{PushMeanMs: neg}, func(t *wire.Telemetry) bool { return t.PushMeanMs != nil }, false},
		{"pull too large", wire.Telemetry{PullMeanMs: huge}, func(t *wire.Telemetry) bool { return t.PullMeanMs != nil }, false},
		{"apply garbage", wire.Telemetry{ApplyMeanMs: nump("abc")}, func(t *wire.Telemetry) bool { return t.ApplyMeanMs != nil }, false},
		{"paced negative", wire.Telemetry{PacedSeconds: neg}, func(t *wire.Telemetry) bool { return t.PacedSeconds != nil }, false},
		{"paced ok zero", wire.Telemetry{PacedSeconds: nump("0")}, func(t *wire.Telemetry) bool { return t.PacedSeconds != nil }, true},
		{"attempts negative", wire.Telemetry{AttemptsTotal: i64p(-3)}, func(t *wire.Telemetry) bool { return t.AttemptsTotal != nil }, false},
		{"retries too large", wire.Telemetry{RetriesTotal: i64p(maxTelemetryInt + 1)}, func(t *wire.Telemetry) bool { return t.RetriesTotal != nil }, false},
		{"attempts ok", wire.Telemetry{AttemptsTotal: i64p(100), RetriesTotal: i64p(5)}, func(t *wire.Telemetry) bool { return t.AttemptsTotal != nil && t.RetriesTotal != nil }, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			log := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			tel := tc.tel
			dropInvalidCallFields(log, "store1", &tel)
			if got := tc.keep(&tel); got != tc.want {
				t.Fatalf("field kept = %v, want %v", got, tc.want)
			}
			if !tc.want && !strings.Contains(logs.String(), "level=DEBUG") {
				t.Fatalf("dropped field not logged at DEBUG: %q", logs.String())
			}
			if tc.want && logs.Len() != 0 {
				t.Fatalf("valid field logged: %q", logs.String())
			}
			// The report as a whole stays valid: a dropped new field never
			// rejects the hello telemetry.
			if _, ok := prepareTelemetryReport(&tel, nil, time.Unix(0, 0)); !ok {
				t.Fatal("report rejected after dropping call fields")
			}
		})
	}
	dropInvalidCallFields(slog.New(slog.NewTextHandler(io.Discard, nil)), "n", nil) // nil is a no-op
}

func TestD037_PrepareTelemetry_ClockOffset(t *testing.T) {
	at := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	off := 2500 * time.Millisecond

	payload, ok := prepareTelemetryWithClock(&wire.Telemetry{UptimeS: i64p(5), PushMeanMs: nump("3.5")}, nil, at, &off)
	if !ok {
		t.Fatal("report rejected")
	}
	var got map[string]json.RawMessage
	if err := json.Unmarshal([]byte(payload), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if string(got["clock_offset_ms"]) != "2500" {
		t.Fatalf("clock_offset_ms = %s in %s, want 2500", got["clock_offset_ms"], payload)
	}
	if string(got["push_mean_ms"]) != "3.5" {
		t.Fatalf("push_mean_ms = %s", got["push_mean_ms"])
	}

	neg := -1500 * time.Millisecond
	payload, _ = prepareTelemetryWithClock(&wire.Telemetry{UptimeS: i64p(5)}, nil, at, &neg)
	if !strings.Contains(payload, `"clock_offset_ms":-1500`) {
		t.Fatalf("negative offset lost: %s", payload)
	}

	// Absurd offsets (a zero or garbage agent clock) are dropped, the rest of
	// the report is kept.
	absurd := 400 * 24 * time.Hour
	payload, ok = prepareTelemetryWithClock(&wire.Telemetry{UptimeS: i64p(5)}, nil, at, &absurd)
	if !ok || strings.Contains(payload, "clock_offset_ms") {
		t.Fatalf("absurd offset stored: ok=%v %s", ok, payload)
	}

	// Without an offset the old shape is unchanged.
	payload, _ = prepareTelemetryWithClock(&wire.Telemetry{UptimeS: i64p(5)}, nil, at, nil)
	if strings.Contains(payload, "clock_offset_ms") {
		t.Fatalf("offset present without a clock: %s", payload)
	}
}

func TestD037_AgentCannotSetClockOffset(t *testing.T) {
	// clock_offset_ms is computed by the hub; an agent value is an unknown
	// telemetry key and is dropped by the lenient decoder.
	body := `{"node_id":"n","agent_version":"1","schema_version":1,"config_version":0,"clock":"2026-12-16T10:00:00Z","lag":{},"telemetry":{"uptime_s":5,"clock_offset_ms":99999}}`
	var req wire.HelloRequest
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		t.Fatalf("decode: %v", err)
	}
	payload, ok := prepareTelemetryReport(req.Telemetry, nil, time.Unix(0, 0))
	if !ok || strings.Contains(payload, "clock_offset_ms") {
		t.Fatalf("agent-supplied offset stored: ok=%v %s", ok, payload)
	}
}
