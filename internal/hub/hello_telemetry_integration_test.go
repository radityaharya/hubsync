//go:build integration

package hub_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"hubsync/internal/hub"
	"hubsync/internal/wire"
)

func helloBodyWithTelemetry(t *testing.T, nodeID string, telemetryJSON string) []byte {
	t.Helper()
	return []byte(`{"node_id":"` + nodeID + `","agent_version":"0.1.0","schema_version":1,"config_version":0,` +
		`"clock":"2026-12-16T10:00:00Z","lag":{},"telemetry":` + telemetryJSON + `}`)
}

func TestD027_Hub_HelloTelemetryStored(t *testing.T) {
	env := newTestEnv(t)
	const token = "tok-telemetry"
	insertNode(t, env.pool, "store1", "store", "active", hub.HashToken(token))

	rec := doHello(t, env.srv.Handler(), "store1", token,
		helloBodyWithTelemetry(t, "store1", `{"uptime_s":90,"db_bytes":4096,"compression":"zstd"}`))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var raw string
	if err := env.pool.QueryRow(context.Background(),
		`SELECT value FROM hs_meta WHERE key = 'telemetry:store1'`).Scan(&raw); err != nil {
		t.Fatalf("read stored telemetry: %v", err)
	}
	var got map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatalf("stored telemetry is not JSON: %v (%s)", err, raw)
	}
	if string(got["uptime_s"]) != "90" || string(got["db_bytes"]) != "4096" ||
		string(got["compression"]) != `"zstd"` {
		t.Fatalf("stored telemetry = %s", raw)
	}
	var atStr string
	if err := json.Unmarshal(got["at"], &atStr); err != nil {
		t.Fatalf("decode at: %v", err)
	}
	at, err := time.Parse(time.RFC3339Nano, atStr)
	if err != nil || !at.Equal(env.clk.T) {
		t.Fatalf("stored at = %q (%v), want %v", atStr, err, env.clk.T)
	}

	// A second hello overwrites the latest telemetry.
	rec = doHello(t, env.srv.Handler(), "store1", token,
		helloBodyWithTelemetry(t, "store1", `{"uptime_s":120}`))
	if rec.Code != http.StatusOK {
		t.Fatalf("second status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if err := env.pool.QueryRow(context.Background(),
		`SELECT value FROM hs_meta WHERE key = 'telemetry:store1'`).Scan(&raw); err != nil {
		t.Fatalf("read overwritten telemetry: %v", err)
	}
	got = map[string]json.RawMessage{}
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatalf("decode overwritten telemetry: %v", err)
	}
	if string(got["uptime_s"]) != "120" {
		t.Fatalf("overwritten telemetry = %s", raw)
	}
	if _, ok := got["db_bytes"]; ok {
		t.Fatalf("old db_bytes survived overwrite: %s", raw)
	}
}

func TestD027_Hub_HelloTelemetryOldAndGarbage(t *testing.T) {
	env := newTestEnv(t)
	const oldToken = "tok-old"
	const garbageToken = "tok-garbage"
	insertNode(t, env.pool, "old1", "store", "active", hub.HashToken(oldToken))
	insertNode(t, env.pool, "garbage1", "store", "active", hub.HashToken(garbageToken))

	// Old agent: no telemetry field at all.
	rec := doHello(t, env.srv.Handler(), "old1", oldToken, helloBody(t, "old1", 1))
	if rec.Code != http.StatusOK {
		t.Fatalf("old-style hello status = %d, want 200: %s", rec.Code, rec.Body.String())
	}

	cases := []struct {
		name string
		body []byte
	}{
		{"negative", helloBodyWithTelemetry(t, "garbage1", `{"uptime_s":-5}`)},
		{"wrong type", helloBodyWithTelemetry(t, "garbage1", `{"uptime_s":"lots"}`)},
		{"bad compression", helloBodyWithTelemetry(t, "garbage1", `{"compression":"lz4"}`)},
		{"over 4 KiB", helloBodyWithTelemetry(t, "garbage1", `{"blob":"`+strings.Repeat("a", 5000)+`"}`)},
		{"not object", helloBodyWithTelemetry(t, "garbage1", `"oops"`)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := doHello(t, env.srv.Handler(), "garbage1", garbageToken, tc.body)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
			}
			var resp wire.HelloResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode hello response: %v", err)
			}
			var n int64
			if err := env.pool.QueryRow(context.Background(),
				`SELECT count(*) FROM hs_meta WHERE key = 'telemetry:garbage1'`).Scan(&n); err != nil {
				t.Fatalf("count telemetry keys: %v", err)
			}
			if n != 0 {
				t.Fatalf("garbage telemetry was stored")
			}
			if err := env.pool.QueryRow(context.Background(),
				`SELECT count(*) FROM hs_meta WHERE key = 'telemetry:old1'`).Scan(&n); err != nil {
				t.Fatalf("count old telemetry keys: %v", err)
			}
			if n != 0 {
				t.Fatalf("old-style hello stored telemetry")
			}
		})
	}
}
