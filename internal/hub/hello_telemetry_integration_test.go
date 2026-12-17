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

func helloBodyVersion(t *testing.T, nodeID, version string) []byte {
	t.Helper()
	b, err := json.Marshal(wire.HelloRequest{
		NodeID:        nodeID,
		AgentVersion:  version,
		SchemaVersion: 1,
		ConfigVersion: 0,
		Clock:         time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC),
		Lag:           map[string]wire.LagInfo{},
	})
	if err != nil {
		t.Fatalf("marshal hello: %v", err)
	}
	return b
}

func helloBodyLag(t *testing.T, nodeID, lagJSON, telemetryJSON string) []byte {
	t.Helper()
	body := `{"node_id":"` + nodeID + `","agent_version":"0.1.0","schema_version":1,"config_version":0,` +
		`"clock":"2026-12-16T10:00:00Z","lag":` + lagJSON
	if telemetryJSON != "" {
		body += `,"telemetry":` + telemetryJSON
	}
	return []byte(body + `}`)
}

func storedMeta(t *testing.T, env *testEnv, key string) (string, bool) {
	t.Helper()
	var raw string
	err := env.pool.QueryRow(context.Background(), `SELECT value FROM hs_meta WHERE key = $1`, key).Scan(&raw)
	if err != nil {
		if err.Error() == "no rows in result set" {
			return "", false
		}
		t.Fatalf("read hs_meta %s: %v", key, err)
	}
	return raw, true
}

func TestD027_Hub_AgentVersionStored(t *testing.T) {
	env := newTestEnv(t)
	const token = "tok-version"
	insertNode(t, env.pool, "store1", "store", "active", hub.HashToken(token))

	rec := doHello(t, env.srv.Handler(), "store1", token, helloBodyVersion(t, "store1", "1.2.3"))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if got, ok := storedMeta(t, env, "agent_version:store1"); !ok || got != "1.2.3" {
		t.Fatalf("stored agent_version = %q (present %v), want 1.2.3", got, ok)
	}

	// Tamper the stored value: the same version must hit the in-memory cache
	// and not write the row again.
	if _, err := env.pool.Exec(context.Background(),
		`UPDATE hs_meta SET value = 'tampered' WHERE key = 'agent_version:store1'`); err != nil {
		t.Fatalf("tamper agent_version: %v", err)
	}
	rec = doHello(t, env.srv.Handler(), "store1", token, helloBodyVersion(t, "store1", "1.2.3"))
	if rec.Code != http.StatusOK {
		t.Fatalf("same-version status = %d, want 200", rec.Code)
	}
	if got, _ := storedMeta(t, env, "agent_version:store1"); got != "tampered" {
		t.Fatalf("unchanged version wrote hs_meta: got %q, want tampered", got)
	}

	rec = doHello(t, env.srv.Handler(), "store1", token, helloBodyVersion(t, "store1", "1.3.0"))
	if rec.Code != http.StatusOK {
		t.Fatalf("changed-version status = %d, want 200", rec.Code)
	}
	if got, _ := storedMeta(t, env, "agent_version:store1"); got != "1.3.0" {
		t.Fatalf("changed version = %q, want 1.3.0", got)
	}
}

func TestD027_Hub_AgentVersionInvalidIgnored(t *testing.T) {
	env := newTestEnv(t)
	cases := []struct {
		node    string
		version string
	}{
		{"bad-space", "1.2.3 bad"},
		{"bad-slash", "1.2.3/evil"},
		{"bad-long", "12345678901234567890123456789012345678901"},
		{"bad-empty", ""},
	}
	for _, tc := range cases {
		t.Run(tc.node, func(t *testing.T) {
			token := "tok-" + tc.node
			insertNode(t, env.pool, tc.node, "store", "active", hub.HashToken(token))
			rec := doHello(t, env.srv.Handler(), tc.node, token, helloBodyVersion(t, tc.node, tc.version))
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
			}
			if got, ok := storedMeta(t, env, "agent_version:"+tc.node); ok {
				t.Fatalf("invalid agent_version %q stored as %q", tc.version, got)
			}
		})
	}

	// Invalid version does not overwrite an existing valid one.
	const token = "tok-keep"
	insertNode(t, env.pool, "keep1", "store", "active", hub.HashToken(token))
	doHello(t, env.srv.Handler(), "keep1", token, helloBodyVersion(t, "keep1", "1.0.0"))
	rec := doHello(t, env.srv.Handler(), "keep1", token, helloBodyVersion(t, "keep1", "bad version"))
	if rec.Code != http.StatusOK {
		t.Fatalf("invalid update status = %d, want 200", rec.Code)
	}
	if got, _ := storedMeta(t, env, "agent_version:keep1"); got != "1.0.0" {
		t.Fatalf("invalid version overwrote stored: %q, want 1.0.0", got)
	}
}

func TestD027_Hub_LagStoredInTelemetry(t *testing.T) {
	env := newTestEnv(t)
	const token = "tok-lag"
	insertNode(t, env.pool, "store1", "store", "active", hub.HashToken(token))

	body := helloBodyLag(t, "store1",
		`{"trading":{"pending_txns":2,"oldest_age_s":30}}`, `{"uptime_s":90}`)
	rec := doHello(t, env.srv.Handler(), "store1", token, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	raw, ok := storedMeta(t, env, "telemetry:store1")
	if !ok {
		t.Fatal("telemetry:store1 not stored")
	}
	var got struct {
		UptimeS int64 `json:"uptime_s"`
		Lag     map[string]struct {
			PendingTxns int64 `json:"pending_txns"`
			OldestAgeS  int64 `json:"oldest_age_s"`
		} `json:"lag"`
	}
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatalf("decode stored telemetry: %v (%s)", err, raw)
	}
	if got.UptimeS != 90 || got.Lag["trading"].PendingTxns != 2 || got.Lag["trading"].OldestAgeS != 30 {
		t.Fatalf("stored telemetry = %s", raw)
	}

	// Negative lag entries are not stored; the hello still succeeds.
	const negToken = "tok-neg"
	insertNode(t, env.pool, "neg1", "store", "active", hub.HashToken(negToken))
	rec = doHello(t, env.srv.Handler(), "neg1", negToken,
		helloBodyLag(t, "neg1", `{"trading":{"pending_txns":-1,"oldest_age_s":3}}`, `{"uptime_s":5}`))
	if rec.Code != http.StatusOK {
		t.Fatalf("negative lag status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	raw, ok = storedMeta(t, env, "telemetry:neg1")
	if !ok {
		t.Fatal("telemetry:neg1 not stored for valid telemetry")
	}
	var neg struct {
		UptimeS int64                      `json:"uptime_s"`
		Lag     map[string]json.RawMessage `json:"lag"`
	}
	if err := json.Unmarshal([]byte(raw), &neg); err != nil {
		t.Fatalf("decode neg telemetry: %v (%s)", err, raw)
	}
	if neg.UptimeS != 5 || len(neg.Lag) != 0 {
		t.Fatalf("negative lag stored: %s", raw)
	}

	// Old agent without telemetry still has its lag stored (lag-only report).
	const oldToken = "tok-old-lag"
	insertNode(t, env.pool, "oldlag1", "store", "active", hub.HashToken(oldToken))
	rec = doHello(t, env.srv.Handler(), "oldlag1", oldToken,
		helloBodyLag(t, "oldlag1", `{"trading":{"pending_txns":4,"oldest_age_s":7}}`, ""))
	if rec.Code != http.StatusOK {
		t.Fatalf("old agent lag status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	raw, ok = storedMeta(t, env, "telemetry:oldlag1")
	if !ok {
		t.Fatal("lag-only hello was not stored")
	}
	var old struct {
		Lag map[string]struct {
			PendingTxns int64 `json:"pending_txns"`
			OldestAgeS  int64 `json:"oldest_age_s"`
		} `json:"lag"`
		At string `json:"at"`
	}
	if err := json.Unmarshal([]byte(raw), &old); err != nil {
		t.Fatalf("decode old lag telemetry: %v (%s)", err, raw)
	}
	if old.Lag["trading"].PendingTxns != 4 || old.Lag["trading"].OldestAgeS != 7 || old.At == "" {
		t.Fatalf("old lag stored report = %s", raw)
	}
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

func TestD037_Hub_ClockOffsetAndCallFieldsStored(t *testing.T) {
	env := newTestEnv(t)
	const token = "tok-clock"
	insertNode(t, env.pool, "clk1", "store", "active", hub.HashToken(token))

	// The hub clock is 10:00:00; the agent says 10:00:03.25.
	body := []byte(`{"node_id":"clk1","agent_version":"0.1.0","schema_version":1,"config_version":0,` +
		`"clock":"2026-12-16T10:00:03.25Z","lag":{},"telemetry":{"uptime_s":5,"push_mean_ms":12.5,"pull_mean_ms":3,` +
		`"apply_mean_ms":41.25,"attempts_total":200,"retries_total":10,"paced_seconds":7,"clock_offset_ms":-1}}`)
	rec := doHello(t, env.srv.Handler(), "clk1", token, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	raw, ok := storedMeta(t, env, "telemetry:clk1")
	if !ok {
		t.Fatal("telemetry not stored")
	}
	var got map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatalf("decode %q: %v", raw, err)
	}
	want := map[string]string{
		"clock_offset_ms": "3250", "push_mean_ms": "12.5", "pull_mean_ms": "3", "apply_mean_ms": "41.25",
		"attempts_total": "200", "retries_total": "10", "paced_seconds": "7",
	}
	for k, v := range want {
		if string(got[k]) != v {
			t.Errorf("%s = %s, want %s (stored %s)", k, got[k], v, raw)
		}
	}
}

func TestD037_Hub_InvalidCallFieldsDroppedNotRejected(t *testing.T) {
	env := newTestEnv(t)
	const token = "tok-badcall"
	insertNode(t, env.pool, "bad1", "store", "active", hub.HashToken(token))
	body := helloBodyWithTelemetry(t, "bad1",
		`{"uptime_s":9,"push_mean_ms":-4,"pull_mean_ms":1e300,"attempts_total":-1,"retries_total":3,"paced_seconds":-0.5}`)
	rec := doHello(t, env.srv.Handler(), "bad1", token, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	raw, ok := storedMeta(t, env, "telemetry:bad1")
	if !ok {
		t.Fatal("report with some invalid new fields was rejected as a whole")
	}
	var got map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	for _, k := range []string{"push_mean_ms", "pull_mean_ms", "attempts_total", "paced_seconds"} {
		if _, has := got[k]; has {
			t.Errorf("invalid %s stored: %s", k, raw)
		}
	}
	if string(got["uptime_s"]) != "9" || string(got["retries_total"]) != "3" {
		t.Errorf("valid fields lost: %s", raw)
	}
}
