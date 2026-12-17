package wire

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestWire_Hello(t *testing.T) {
	t.Run("request fields", func(t *testing.T) {
		clockTime := time.Date(2026, 12, 16, 2, 11, 9, 0, time.UTC)
		req := HelloRequest{
			NodeID:        "store-017",
			AgentVersion:  "1.2.3",
			SchemaVersion: 12,
			ConfigVersion: 4,
			Clock:         clockTime,
			Lag: map[string]LagInfo{
				"trading": {PendingTxns: 5, OldestAgeS: 30},
			},
		}
		b, err := json.Marshal(req)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		want := `{"node_id":"store-017","agent_version":"1.2.3","schema_version":12,"config_version":4,"clock":"2026-12-16T02:11:09Z","lag":{"trading":{"pending_txns":5,"oldest_age_s":30}}}`
		if string(b) != want {
			t.Fatalf("json = %s\nwant %s", b, want)
		}
		assertExactKeys(t, b, []string{"node_id", "agent_version", "schema_version", "config_version", "clock", "lag"})

		var got HelloRequest
		if err := json.Unmarshal([]byte(want), &got); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if got.NodeID != req.NodeID || got.AgentVersion != req.AgentVersion ||
			got.SchemaVersion != req.SchemaVersion || got.ConfigVersion != req.ConfigVersion ||
			!got.Clock.Equal(req.Clock) || !reflect.DeepEqual(got.Lag, req.Lag) {
			t.Fatalf("round trip mismatch: got %+v want %+v", got, req)
		}
	})

	t.Run("lag info fields", func(t *testing.T) {
		b, err := json.Marshal(LagInfo{PendingTxns: 1, OldestAgeS: 2})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		if string(b) != `{"pending_txns":1,"oldest_age_s":2}` {
			t.Fatalf("json = %s", b)
		}
		assertExactKeys(t, b, []string{"pending_txns", "oldest_age_s"})
	})

	t.Run("response fields", func(t *testing.T) {
		resp := HelloResponse{
			ServerTime:    time.Date(2026, 12, 16, 2, 11, 10, 0, time.UTC),
			ConfigVersion: 4,
			NodeStatus:    "active",
			RetryAfterS:   map[string]int{"stocktake": 30},
			Directives:    []string{"reload_required"},
		}
		b, err := json.Marshal(resp)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		want := `{"server_time":"2026-12-16T02:11:10Z","config_version":4,"node_status":"active","retry_after_s":{"stocktake":30},"directives":["reload_required"]}`
		if string(b) != want {
			t.Fatalf("json = %s\nwant %s", b, want)
		}
		assertExactKeys(t, b, []string{"server_time", "config_version", "node_status", "retry_after_s", "directives"})

		var got HelloResponse
		if err := json.Unmarshal([]byte(want), &got); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if !got.ServerTime.Equal(resp.ServerTime) || got.ConfigVersion != resp.ConfigVersion ||
			got.NodeStatus != resp.NodeStatus || !reflect.DeepEqual(got.RetryAfterS, resp.RetryAfterS) ||
			!reflect.DeepEqual(got.Directives, resp.Directives) {
			t.Fatalf("round trip mismatch: got %+v want %+v", got, resp)
		}
	})

	t.Run("nil collections encode as empty", func(t *testing.T) {
		resp := HelloResponse{
			ServerTime:    time.Date(2026, 12, 16, 2, 11, 10, 0, time.UTC),
			ConfigVersion: 0,
			NodeStatus:    "active",
		}
		b, err := json.Marshal(resp)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		want := `{"server_time":"2026-12-16T02:11:10Z","config_version":0,"node_status":"active","retry_after_s":{},"directives":[]}`
		if string(b) != want {
			t.Fatalf("json = %s\nwant %s", b, want)
		}
		var got map[string]json.RawMessage
		if err := json.Unmarshal(b, &got); err != nil {
			t.Fatalf("unmarshal object: %v", err)
		}
		if string(got["retry_after_s"]) != "{}" {
			t.Fatalf("retry_after_s = %s, want {}", got["retry_after_s"])
		}
		if string(got["directives"]) != "[]" {
			t.Fatalf("directives = %s, want []", got["directives"])
		}
	})

	t.Run("zero value response encodes empty collections", func(t *testing.T) {
		b, err := json.Marshal(HelloResponse{})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		var got map[string]json.RawMessage
		if err := json.Unmarshal(b, &got); err != nil {
			t.Fatalf("unmarshal object: %v", err)
		}
		if string(got["retry_after_s"]) != "{}" {
			t.Fatalf("retry_after_s = %s, want {}", got["retry_after_s"])
		}
		if string(got["directives"]) != "[]" {
			t.Fatalf("directives = %s, want []", got["directives"])
		}
	})

	t.Run("empty collections encode as empty", func(t *testing.T) {
		resp := HelloResponse{
			ServerTime:    time.Date(2026, 12, 16, 2, 11, 10, 0, time.UTC),
			ConfigVersion: 0,
			NodeStatus:    "active",
			RetryAfterS:   map[string]int{},
			Directives:    []string{},
		}
		b, err := json.Marshal(resp)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		want := `{"server_time":"2026-12-16T02:11:10Z","config_version":0,"node_status":"active","retry_after_s":{},"directives":[]}`
		if string(b) != want {
			t.Fatalf("json = %s\nwant %s", b, want)
		}
	})
}

func TestD027_HelloTelemetry(t *testing.T) {
	t.Run("old request without telemetry still decodes", func(t *testing.T) {
		raw := `{"node_id":"store-017","agent_version":"1.2.3","schema_version":12,"config_version":4,"clock":"2026-12-16T02:11:09Z","lag":{}}`
		var req HelloRequest
		dec := json.NewDecoder(strings.NewReader(raw))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil {
			t.Fatalf("decode old hello: %v", err)
		}
		if req.Telemetry != nil {
			t.Fatalf("telemetry = %+v, want nil", req.Telemetry)
		}
		b, err := json.Marshal(req)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		if bytes.Contains(b, []byte("telemetry")) {
			t.Fatalf("telemetry field emitted when nil: %s", b)
		}
	})

	t.Run("telemetry json names and round trip", func(t *testing.T) {
		i := int64(7)
		f := json.Number("1.25")
		tel := Telemetry{
			UptimeS:           &i,
			DiskFreeBytes:     &i,
			DiskTotalBytes:    &i,
			DBBytes:           &i,
			OutboxRows:        &i,
			OutboxOldestAgeS:  &i,
			CaptureMeanMs:     &f,
			MemoryBytes:       &i,
			Goroutines:        &i,
			OldestOpenTxnAgeS: &i,
			Compression:       "zstd",
			RTTMs:             &f,
			Retries:           &i,
			Timeouts:          &i,
			SentTodayRows:     &i,
			ReceivedTodayRows: &i,
			BacklogRows:       &i,
			BacklogTxns:       &i,
			PushMeanMs:        &f,
			PullMeanMs:        &f,
			ApplyMeanMs:       &f,
			AttemptsTotal:     &i,
			RetriesTotal:      &i,
			PacedSeconds:      &f,
		}
		b, err := json.Marshal(tel)
		if err != nil {
			t.Fatalf("marshal telemetry: %v", err)
		}
		assertExactKeys(t, b, []string{
			"uptime_s", "disk_free_bytes", "disk_total_bytes", "db_bytes",
			"outbox_rows", "outbox_oldest_age_s", "capture_mean_ms",
			"memory_bytes", "goroutines",
			"oldest_open_txn_age_s", "compression", "rtt_ms", "retries",
			"timeouts", "sent_today_rows", "received_today_rows",
			"backlog_rows", "backlog_txns",
			"push_mean_ms", "pull_mean_ms", "apply_mean_ms",
			"attempts_total", "retries_total", "paced_seconds",
		})
		var got Telemetry
		if err := json.Unmarshal(b, &got); err != nil {
			t.Fatalf("unmarshal telemetry: %v", err)
		}
		if !reflect.DeepEqual(got, tel) {
			t.Fatalf("round trip mismatch: got %+v want %+v", got, tel)
		}
		req := HelloRequest{NodeID: "store-017", Telemetry: &tel}
		rb, err := json.Marshal(req)
		if err != nil {
			t.Fatalf("marshal hello: %v", err)
		}
		if !bytes.Contains(rb, []byte(`"telemetry":{`)) {
			t.Fatalf("hello request missing telemetry: %s", rb)
		}
	})

	t.Run("strict top level lenient telemetry", func(t *testing.T) {
		body := `{"node_id":"store-017","agent_version":"1","schema_version":1,"config_version":0,"clock":"2026-12-16T02:11:09Z","lag":{},"telemetry":{"uptime_s":5,"future_gauge":99}}`
		var req HelloRequest
		dec := json.NewDecoder(strings.NewReader(body))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil {
			t.Fatalf("decode hello with unknown telemetry field: %v", err)
		}
		if req.Telemetry == nil || req.Telemetry.UptimeS == nil ||
			*req.Telemetry.UptimeS != 5 {
			t.Fatalf("telemetry = %+v, want uptime_s=5", req.Telemetry)
		}

		topUnknown := `{"node_id":"store-017","agent_version":"1","schema_version":1,"config_version":0,"clock":"2026-12-16T02:11:09Z","lag":{},"bogus":1}`
		var other HelloRequest
		dec = json.NewDecoder(strings.NewReader(topUnknown))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&other); err == nil {
			t.Fatal("top-level unknown field was accepted")
		}
	})

	t.Run("malformed telemetry does not fail decode", func(t *testing.T) {
		body := `{"node_id":"store-017","agent_version":"1","schema_version":1,"config_version":0,"clock":"2026-12-16T02:11:09Z","lag":{},"telemetry":{"uptime_s":"lots"}}`
		var req HelloRequest
		dec := json.NewDecoder(strings.NewReader(body))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil {
			t.Fatalf("decode hello with malformed telemetry: %v", err)
		}
		if req.Telemetry != nil {
			t.Fatalf("telemetry = %+v, want nil for malformed telemetry", req.Telemetry)
		}
	})
}

func assertExactKeys(t *testing.T, raw []byte, want []string) {
	t.Helper()
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("unmarshal object: %v", err)
	}
	if len(m) != len(want) {
		t.Fatalf("keys = %d (%v), want %d (%v)", len(m), m, len(want), want)
	}
	for _, k := range want {
		if _, ok := m[k]; !ok {
			t.Fatalf("missing key %q in %s", k, raw)
		}
	}
}
