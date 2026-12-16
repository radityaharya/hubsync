//go:build integration

package agent_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/agent"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

type helloRecorder struct {
	mu     sync.Mutex
	bodies [][]byte
	base   http.RoundTripper
}

func (r *helloRecorder) RoundTrip(req *http.Request) (*http.Response, error) {
	var body []byte
	if req.Body != nil {
		body, _ = io.ReadAll(req.Body)
		_ = req.Body.Close()
		req.Body = io.NopCloser(bytes.NewReader(body))
	}
	if req.URL.Path == "/v1/hello" {
		r.mu.Lock()
		r.bodies = append(r.bodies, body)
		r.mu.Unlock()
	}
	base := r.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(req)
}

func (r *helloRecorder) helloBodies() [][]byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][]byte, len(r.bodies))
	copy(out, r.bodies)
	return out
}

func TestD027_AgentTelemetry_HelloToRealHub(t *testing.T) {
	ctx := context.Background()
	h := testutil.StartHub(t)

	spoke := testutil.NewMigratedDB(t, "store1")
	const channel = "trading"
	for _, q := range []string{
		`INSERT INTO hs_channel (channel) VALUES ('` + channel + `')`,
		`CREATE TABLE public.t_telemetry (id int PRIMARY KEY)`,
		`CREATE TRIGGER hs_cap_row AFTER INSERT ON public.t_telemetry
		 FOR EACH ROW EXECUTE FUNCTION hs_capture_row('` + channel + `', 'id')`,
		`INSERT INTO public.t_telemetry VALUES (1), (2)`,
	} {
		if _, err := spoke.Exec(ctx, q); err != nil {
			t.Fatalf("spoke exec %q: %v", q, err)
		}
	}

	token, err := admin.RegisterNode(ctx, h.Pool, "store1", "store", rand.Reader)
	if err != nil {
		t.Fatalf("register store1: %v", err)
	}
	if _, err := h.Pool.Exec(ctx, `UPDATE hs_node SET status = 'active' WHERE node_id = 'store1'`); err != nil {
		t.Fatalf("activate store1: %v", err)
	}

	rec := &helloRecorder{}
	a, err := agent.New(agent.Options{
		NodeID:       "store1",
		HubURL:       h.URL,
		Token:        token,
		HTTPClient:   &http.Client{Transport: rec},
		Pool:         spoke,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		Version:      "test",
		PollInterval: 50 * time.Millisecond,
		Registry:     prometheus.NewRegistry(),
	})
	if err != nil {
		t.Fatalf("agent.New: %v", err)
	}
	if _, err := a.Hello(ctx); err != nil {
		t.Fatalf("Hello against real hub: %v", err)
	}

	bodies := rec.helloBodies()
	if len(bodies) != 1 {
		t.Fatalf("recorded hello bodies = %d, want 1", len(bodies))
	}
	var req wire.HelloRequest
	if err := json.Unmarshal(bodies[0], &req); err != nil {
		t.Fatalf("decode recorded hello: %v", err)
	}
	if len(req.Lag) == 0 {
		t.Fatalf("hello lag map is empty after capturing rows: %s", bodies[0])
	}
	lag, ok := req.Lag[channel]
	if !ok || lag.PendingTxns != 1 || lag.OldestAgeS < 0 {
		t.Fatalf("hello lag = %+v, want %s pending_txns=1", req.Lag, channel)
	}
	if req.Telemetry == nil {
		t.Fatal("hello telemetry is nil")
	}
	if req.Telemetry.DBBytes == nil || *req.Telemetry.DBBytes <= 0 {
		t.Errorf("telemetry db_bytes = %v, want > 0", req.Telemetry.DBBytes)
	}
	if req.Telemetry.UptimeS == nil || *req.Telemetry.UptimeS < 0 {
		t.Errorf("telemetry uptime_s = %v, want >= 0", req.Telemetry.UptimeS)
	}

	var raw string
	if err := h.Pool.QueryRow(ctx,
		`SELECT value FROM hs_meta WHERE key = 'telemetry:store1'`).Scan(&raw); err != nil {
		t.Fatalf("read hub telemetry:store1: %v", err)
	}
	var stored map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &stored); err != nil {
		t.Fatalf("decode stored telemetry: %v (%s)", err, raw)
	}
	var dbBytes, uptime int64
	if err := json.Unmarshal(stored["db_bytes"], &dbBytes); err != nil || dbBytes <= 0 {
		t.Fatalf("stored db_bytes = %s (%v), want > 0", stored["db_bytes"], err)
	}
	if err := json.Unmarshal(stored["uptime_s"], &uptime); err != nil || uptime < 0 {
		t.Fatalf("stored uptime_s = %s (%v), want >= 0", stored["uptime_s"], err)
	}
	if len(stored["at"]) == 0 {
		t.Fatalf("stored telemetry missing at: %s", raw)
	}

	// An old-style hello without telemetry still works.
	oldToken, err := admin.RegisterNode(ctx, h.Pool, "store2", "store", rand.Reader)
	if err != nil {
		t.Fatalf("register store2: %v", err)
	}
	oldBody, err := json.Marshal(wire.HelloRequest{
		NodeID:       "store2",
		AgentVersion: "old",
		Clock:        time.Now().UTC(),
		Lag:          map[string]wire.LagInfo{},
	})
	if err != nil {
		t.Fatalf("marshal old hello: %v", err)
	}
	if code, body := postHello(t, h.URL, "store2", oldToken, oldBody); code != http.StatusOK {
		t.Fatalf("old-style hello status = %d, want 200: %s", code, body)
	}
	var n int64
	if err := h.Pool.QueryRow(ctx,
		`SELECT count(*) FROM hs_meta WHERE key = 'telemetry:store2'`).Scan(&n); err != nil {
		t.Fatalf("count store2 telemetry: %v", err)
	}
	if n != 0 {
		t.Fatalf("old-style hello stored telemetry:store2")
	}

	// Garbage telemetry is ignored and the hello still succeeds.
	garbage := []byte(`{"node_id":"store2","agent_version":"old","schema_version":0,"config_version":0,` +
		`"clock":"2026-12-16T10:00:00Z","lag":{},"telemetry":{"uptime_s":"lots","future":1}}`)
	if code, body := postHello(t, h.URL, "store2", oldToken, garbage); code != http.StatusOK {
		t.Fatalf("garbage telemetry hello status = %d, want 200: %s", code, body)
	}
	if err := h.Pool.QueryRow(ctx,
		`SELECT count(*) FROM hs_meta WHERE key = 'telemetry:store2'`).Scan(&n); err != nil {
		t.Fatalf("count store2 telemetry after garbage: %v", err)
	}
	if n != 0 {
		t.Fatalf("garbage telemetry stored telemetry:store2")
	}
}

func postHello(t *testing.T, hubURL, nodeID, token string, body []byte) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
		strings.TrimRight(hubURL, "/")+"/v1/hello", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build hello request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Node-Id", nodeID)
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("POST /v1/hello: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}
