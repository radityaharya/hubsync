package wire

import (
	"encoding/json"
	"reflect"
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
