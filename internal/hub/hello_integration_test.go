//go:build integration

package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/clock"
	"hubsync/internal/db"
	"hubsync/internal/hub"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

type testEnv struct {
	pool *pgxpool.Pool
	srv  *hub.Server
	clk  *clock.Fake
	reg  *prometheus.Registry
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	ctx := context.Background()
	pool := testutil.NewDB(t)
	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("db.Migrate up: %v", err)
	}
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: t0}
	reg := prometheus.NewRegistry()
	srv, err := hub.New(hub.Options{
		NodeID:   "hub",
		Pool:     pool,
		Clock:    clk,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Version:  "test",
		Registry: reg,
	})
	if err != nil {
		t.Fatalf("hub.New: %v", err)
	}
	return &testEnv{pool: pool, srv: srv, clk: clk, reg: reg}
}

func insertNode(t *testing.T, pool *pgxpool.Pool, nodeID, group, status string, hash []byte) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`INSERT INTO hs_node (node_id, node_group, token_hash, status) VALUES ($1, $2, $3, $4)`,
		nodeID, group, hash, status)
	if err != nil {
		t.Fatalf("insert node %s: %v", nodeID, err)
	}
}

func doHello(t *testing.T, h http.Handler, nodeID, token string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/hello", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Node-Id", nodeID)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func helloBody(t *testing.T, nodeID string, schemaVersion int64) []byte {
	t.Helper()
	b, err := json.Marshal(wire.HelloRequest{
		NodeID:        nodeID,
		AgentVersion:  "0.1.0",
		SchemaVersion: schemaVersion,
		ConfigVersion: 0,
		Clock:         time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC),
		Lag:           map[string]wire.LagInfo{},
	})
	if err != nil {
		t.Fatalf("marshal hello: %v", err)
	}
	return b
}

func TestHub_Hello_UpdatesNodeAndConfigVersion(t *testing.T) {
	env := newTestEnv(t)
	const token = "secret-token-store1"
	insertNode(t, env.pool, "store1", "store", "active", hub.HashToken(token))

	rec := doHello(t, env.srv.Handler(), "store1", token, helloBody(t, "store1", 7))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var resp wire.HelloResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v (%s)", err, rec.Body.String())
	}
	if resp.NodeStatus != "active" {
		t.Errorf("node_status = %q, want active", resp.NodeStatus)
	}
	if resp.ConfigVersion != 0 {
		t.Errorf("config_version = %d, want 0 when hs_meta has none", resp.ConfigVersion)
	}
	if !resp.ServerTime.Equal(env.clk.T) {
		t.Errorf("server_time = %v, want %v", resp.ServerTime, env.clk.T)
	}
	if resp.RetryAfterS == nil || len(resp.RetryAfterS) != 0 {
		t.Errorf("retry_after_s = %#v, want non-nil empty", resp.RetryAfterS)
	}
	if resp.Directives == nil || len(resp.Directives) != 0 {
		t.Errorf("directives = %#v, want non-nil empty", resp.Directives)
	}
	if strings.Contains(rec.Body.String(), "reload_required") {
		t.Errorf("M0 must never emit reload_required: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"directives":[]`) {
		t.Errorf("expected directives to encode as []: %s", rec.Body.String())
	}

	var lastSeen time.Time
	var schemaVersion *int
	if err := env.pool.QueryRow(context.Background(),
		`SELECT last_seen, schema_version FROM hs_node WHERE node_id = 'store1'`).
		Scan(&lastSeen, &schemaVersion); err != nil {
		t.Fatalf("query node: %v", err)
	}
	if !lastSeen.Equal(env.clk.T) {
		t.Errorf("last_seen = %v, want %v", lastSeen, env.clk.T)
	}
	if schemaVersion == nil || *schemaVersion != 7 {
		t.Errorf("schema_version = %v, want 7", schemaVersion)
	}

	if _, err := env.pool.Exec(context.Background(),
		`INSERT INTO hs_meta (key, value) VALUES ('config_version', '42')`); err != nil {
		t.Fatalf("insert config_version: %v", err)
	}
	env.clk.Advance(time.Minute)

	rec = doHello(t, env.srv.Handler(), "store1", token, helloBody(t, "store1", 8))
	if rec.Code != http.StatusOK {
		t.Fatalf("second status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	resp = wire.HelloResponse{}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode second response: %v", err)
	}
	if resp.ConfigVersion != 42 {
		t.Errorf("config_version = %d, want 42", resp.ConfigVersion)
	}
	if err := env.pool.QueryRow(context.Background(),
		`SELECT last_seen, schema_version FROM hs_node WHERE node_id = 'store1'`).
		Scan(&lastSeen, &schemaVersion); err != nil {
		t.Fatalf("query node second: %v", err)
	}
	if !lastSeen.Equal(env.clk.T) {
		t.Errorf("second last_seen = %v, want %v", lastSeen, env.clk.T)
	}
	if schemaVersion == nil || *schemaVersion != 8 {
		t.Errorf("second schema_version = %v, want 8", schemaVersion)
	}
}

func TestHub_Hello_Blocked(t *testing.T) {
	for _, status := range []string{"blocked", "disabled"} {
		t.Run(status, func(t *testing.T) {
			env := newTestEnv(t)
			token := "token-" + status
			insertNode(t, env.pool, "store1", "store", status, hub.HashToken(token))

			rec := doHello(t, env.srv.Handler(), "store1", token, helloBody(t, "store1", 1))
			if rec.Code != http.StatusForbidden {
				t.Fatalf("status = %d, want 403: %s", rec.Code, rec.Body.String())
			}
			var envl wire.Envelope
			if err := json.Unmarshal(rec.Body.Bytes(), &envl); err != nil {
				t.Fatalf("decode error envelope: %v", err)
			}
			if envl.Error.Code != "node_blocked" {
				t.Errorf("code = %q, want node_blocked", envl.Error.Code)
			}
		})
	}
}

func TestHub_Hello_Statuses(t *testing.T) {
	cases := []struct {
		status     string
		wantStatus string
		wantReload bool
		wantStored string
	}{
		{"needs_load", "loading", true, "loading"},
		{"loading", "loading", true, "loading"},
		{"active", "active", false, "active"},
	}
	for _, tc := range cases {
		t.Run(tc.status, func(t *testing.T) {
			env := newTestEnv(t)
			token := "token-" + tc.status
			insertNode(t, env.pool, "store1", "store", tc.status, hub.HashToken(token))

			rec := doHello(t, env.srv.Handler(), "store1", token, helloBody(t, "store1", 1))
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
			}
			var resp wire.HelloResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if resp.NodeStatus != tc.wantStatus {
				t.Errorf("node_status = %q, want %q", resp.NodeStatus, tc.wantStatus)
			}
			gotReload := false
			for _, d := range resp.Directives {
				if d == "reload_required" {
					gotReload = true
				}
			}
			if gotReload != tc.wantReload {
				t.Errorf("reload_required directive = %v, want %v (directives=%v)", gotReload, tc.wantReload, resp.Directives)
			}
			var stored string
			if err := env.pool.QueryRow(context.Background(),
				`SELECT status FROM hs_node WHERE node_id = 'store1'`).Scan(&stored); err != nil {
				t.Fatalf("query node status: %v", err)
			}
			if stored != tc.wantStored {
				t.Errorf("stored status = %q, want %q", stored, tc.wantStored)
			}
		})
	}
}

func TestHub_Hello_UnknownJSONField(t *testing.T) {
	env := newTestEnv(t)
	const token = "tok"
	insertNode(t, env.pool, "store1", "store", "active", hub.HashToken(token))

	body := []byte(`{"node_id":"store1","agent_version":"0.1","schema_version":1,"config_version":0,"clock":"2026-12-16T10:00:00Z","lag":{},"unknown_field":true}`)
	rec := doHello(t, env.srv.Handler(), "store1", token, body)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400: %s", rec.Code, rec.Body.String())
	}
	var envl wire.Envelope
	if err := json.Unmarshal(rec.Body.Bytes(), &envl); err != nil {
		t.Fatalf("decode error envelope: %v", err)
	}
	if envl.Error.Code != "bad_batch" {
		t.Errorf("code = %q, want bad_batch", envl.Error.Code)
	}
}

func TestHub_Hello_BodyTooLarge(t *testing.T) {
	env := newTestEnv(t)
	const token = "tok"
	insertNode(t, env.pool, "store1", "store", "active", hub.HashToken(token))

	body := []byte(`{"node_id":"store1","agent_version":"` + strings.Repeat("a", 65<<10) + `"}`)
	rec := doHello(t, env.srv.Handler(), "store1", token, body)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413: %s", rec.Code, rec.Body.String())
	}
	var envl wire.Envelope
	if err := json.Unmarshal(rec.Body.Bytes(), &envl); err != nil {
		t.Fatalf("decode error envelope: %v", err)
	}
	if envl.Error.Code != "too_large" {
		t.Errorf("code = %q, want too_large", envl.Error.Code)
	}
}

func TestHub_Hello_BadBodyStaysBadBatch(t *testing.T) {
	env := newTestEnv(t)
	const token = "tok"
	insertNode(t, env.pool, "store1", "store", "active", hub.HashToken(token))

	valid := helloBody(t, "store1", 1)
	cases := []struct {
		name string
		body []byte
	}{
		{"malformed json", []byte(`{"node_id":`)},
		{"wrong field type", []byte(`{"node_id":123}`)},
		{"trailing data", append(append([]byte{}, valid...), []byte(` {}`)...)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := doHello(t, env.srv.Handler(), "store1", token, tc.body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400: %s", rec.Code, rec.Body.String())
			}
			var envl wire.Envelope
			if err := json.Unmarshal(rec.Body.Bytes(), &envl); err != nil {
				t.Fatalf("decode error envelope: %v", err)
			}
			if envl.Error.Code != "bad_batch" {
				t.Errorf("code = %q, want bad_batch", envl.Error.Code)
			}
		})
	}
}

func TestHub_Hello_SchemaVersionRange(t *testing.T) {
	env := newTestEnv(t)
	const token = "tok"
	insertNode(t, env.pool, "store1", "store", "active", hub.HashToken(token))

	invalid := []int64{-1, -2147483648 - 1, 2147483647 + 1}
	for _, sv := range invalid {
		t.Run(fmt.Sprintf("reject_%d", sv), func(t *testing.T) {
			rec := doHello(t, env.srv.Handler(), "store1", token, helloBody(t, "store1", sv))
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400: %s", rec.Code, rec.Body.String())
			}
			var envl wire.Envelope
			if err := json.Unmarshal(rec.Body.Bytes(), &envl); err != nil {
				t.Fatalf("decode error envelope: %v", err)
			}
			if envl.Error.Code != "bad_batch" {
				t.Errorf("code = %q, want bad_batch", envl.Error.Code)
			}
			if envl.Error.Message != "invalid schema_version" {
				t.Errorf("message = %q, want %q", envl.Error.Message, "invalid schema_version")
			}
			var seen bool
			if err := env.pool.QueryRow(context.Background(),
				`SELECT last_seen IS NOT NULL FROM hs_node WHERE node_id = 'store1'`).
				Scan(&seen); err != nil {
				t.Fatalf("query node: %v", err)
			}
			if seen {
				t.Errorf("invalid schema_version updated last_seen")
			}
		})
	}

	for _, sv := range []int64{0, 2147483647} {
		t.Run(fmt.Sprintf("accept_%d", sv), func(t *testing.T) {
			rec := doHello(t, env.srv.Handler(), "store1", token, helloBody(t, "store1", sv))
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
			}
			var stored *int
			if err := env.pool.QueryRow(context.Background(),
				`SELECT schema_version FROM hs_node WHERE node_id = 'store1'`).
				Scan(&stored); err != nil {
				t.Fatalf("query node: %v", err)
			}
			if stored == nil || int64(*stored) != sv {
				t.Errorf("schema_version = %v, want %d", stored, sv)
			}
		})
	}
}

func TestHub_Readyz_ClosedPool(t *testing.T) {
	env := newTestEnv(t)

	rec := httptest.NewRecorder()
	env.srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("ready status = %d, want 200: %s", rec.Code, rec.Body.String())
	}

	env.pool.Close()

	rec = httptest.NewRecorder()
	env.srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("ready status after close = %d, want 503: %s", rec.Code, rec.Body.String())
	}
	var envl wire.Envelope
	if err := json.Unmarshal(rec.Body.Bytes(), &envl); err != nil {
		t.Fatalf("decode error envelope: %v", err)
	}
	if envl.Error.Code != "unavailable" {
		t.Errorf("code = %q, want unavailable", envl.Error.Code)
	}
}

func TestHub_Metrics_LastSeenGauge(t *testing.T) {
	env := newTestEnv(t)
	const token = "secret-token-store1"
	insertNode(t, env.pool, "store1", "store", "active", hub.HashToken(token))

	rec := doHello(t, env.srv.Handler(), "store1", token, helloBody(t, "store1", 1))
	if rec.Code != http.StatusOK {
		t.Fatalf("hello status = %d, want 200: %s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	env.srv.AdminHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	linePrefix := `hubsync_peer_last_seen_timestamp{peer="store1"} `
	var value float64
	found := false
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, linePrefix) {
			found = true
			v, err := strconv.ParseFloat(strings.TrimSpace(strings.TrimPrefix(line, linePrefix)), 64)
			if err != nil {
				t.Fatalf("parse gauge value from %q: %v", line, err)
			}
			value = v
		}
	}
	if !found {
		t.Fatalf("gauge metric not found in /metrics output:\n%s", body)
	}
	if want := float64(env.clk.T.UnixNano()) / 1e9; math.Abs(value-want) > 1 {
		t.Errorf("gauge value = %v, want approximately %v", value, want)
	}
	if !strings.Contains(body, "go_goroutines") {
		t.Errorf("expected Go collector metrics in admin output")
	}
	if strings.Contains(body, `peer="store2"`) {
		t.Errorf("unexpected peer label in metrics")
	}
}

func TestHub_Hello_ActiveClearsStaleSkipOutboxDrainOverride(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	const token = "token-skip-active"
	insertNode(t, env.pool, "store1", "store", "active", hub.HashToken(token))
	if _, err := env.pool.Exec(ctx,
		`INSERT INTO hs_meta (key, value) VALUES ('reload_skip_outbox_drain:store1', '1')`); err != nil {
		t.Fatalf("seed override: %v", err)
	}

	rec := doHello(t, env.srv.Handler(), "store1", token, helloBody(t, "store1", 1))
	if rec.Code != http.StatusOK {
		t.Fatalf("hello status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var resp wire.HelloResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.NodeStatus != "active" {
		t.Errorf("node_status = %q, want active", resp.NodeStatus)
	}
	for _, d := range resp.Directives {
		if d == "skip_outbox_drain" {
			t.Errorf("active hello advertised skip_outbox_drain: %v", resp.Directives)
		}
	}
	var n int
	if err := env.pool.QueryRow(ctx,
		`SELECT count(*) FROM hs_meta WHERE key = 'reload_skip_outbox_drain:store1'`).Scan(&n); err != nil {
		t.Fatalf("count stale override: %v", err)
	}
	if n != 0 {
		t.Fatalf("stale skip-outbox-drain override rows after active hello = %d, want 0", n)
	}
}

// A hello waiting on a concurrent admin reload's node UPDATE must not use the
// pre-commit snapshot to see the skip-drain override the reload cleared.
func TestHub_Hello_SeesConcurrentReloadClearedSkipOutboxDrain(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	const token = "token-skip-race"
	insertNode(t, env.pool, "store1", "store", "active", hub.HashToken(token))
	if _, err := env.pool.Exec(ctx,
		`INSERT INTO hs_meta (key, value) VALUES ('reload_skip_outbox_drain:store1', '1')`); err != nil {
		t.Fatalf("seed override: %v", err)
	}

	conn, err := env.pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire reload conn: %v", err)
	}
	released := false
	defer func() {
		if !released {
			conn.Release()
		}
	}()
	tx, err := conn.Begin(ctx)
	if err != nil {
		conn.Release()
		released = true
		t.Fatalf("begin reload tx: %v", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, `UPDATE hs_node SET status = 'needs_load' WHERE node_id = 'store1'`); err != nil {
		t.Fatalf("reload update node: %v", err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM hs_meta WHERE key = 'reload_skip_outbox_drain:store1'`); err != nil {
		t.Fatalf("reload clear override: %v", err)
	}

	type helloResult struct {
		rec *httptest.ResponseRecorder
	}
	done := make(chan helloResult, 1)
	body := helloBody(t, "store1", 1)
	go func() {
		req := httptest.NewRequest(http.MethodPost, "/v1/hello", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("X-Node-Id", "store1")
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		env.srv.Handler().ServeHTTP(rec, req)
		done <- helloResult{rec: rec}
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var waiting int
		if err := env.pool.QueryRow(ctx, `
			SELECT count(*) FROM pg_stat_activity
			 WHERE datname = current_database()
			   AND wait_event_type = 'Lock'
			   AND pid <> pg_backend_pid()`).Scan(&waiting); err != nil {
			t.Fatalf("pg_stat_activity: %v", err)
		}
		if waiting > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("hello never blocked on the reload node row lock")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit reload tx: %v", err)
	}
	conn.Release()
	released = true

	var res helloResult
	select {
	case res = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("hello did not return after reload commit")
	}
	if res.rec.Code != http.StatusOK {
		t.Fatalf("hello status = %d, want 200: %s", res.rec.Code, res.rec.Body.String())
	}
	var resp wire.HelloResponse
	if err := json.Unmarshal(res.rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.NodeStatus != "loading" {
		t.Errorf("node_status = %q, want loading", resp.NodeStatus)
	}
	for _, d := range resp.Directives {
		if d == "skip_outbox_drain" {
			t.Errorf("hello after reload advertised stale skip_outbox_drain: %v", resp.Directives)
		}
	}
	var n int
	if err := env.pool.QueryRow(ctx,
		`SELECT count(*) FROM hs_meta WHERE key = 'reload_skip_outbox_drain:store1'`).Scan(&n); err != nil {
		t.Fatalf("count override: %v", err)
	}
	if n != 0 {
		t.Fatalf("override rows = %d, want 0", n)
	}
}
