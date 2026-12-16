//go:build integration

package m2_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/agent"
	"hubsync/internal/syncconf"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

func m2Logger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func m2Exec(t testing.TB, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func m2QueryInt(t testing.TB, pool *pgxpool.Pool, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return n
}

func m2QueryString(t testing.TB, pool *pgxpool.Pool, query string, args ...any) string {
	t.Helper()
	var s string
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&s); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return s
}

func m2ApplySync(t testing.TB, pool *pgxpool.Pool, yaml string, pkCols map[string][]string) (syncconf.Desired, int64) {
	t.Helper()
	f, err := syncconf.Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("parse sync config: %v", err)
	}
	res, err := admin.Apply(context.Background(), pool, f, admin.ApplyOptions{Confirm: true})
	if err != nil {
		t.Fatalf("admin.Apply: %v", err)
	}
	for table, want := range pkCols {
		var got []string
		if err := pool.QueryRow(context.Background(),
			`SELECT pk_cols FROM hs_table WHERE table_name = $1`, table).Scan(&got); err != nil {
			t.Fatalf("read hs_table.pk_cols for %s: %v", table, err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("admin.Apply set %s pk_cols=%v, want %v from catalog", table, got, want)
		}
	}
	return f.Normalize(), res.ConfigVersion
}

func m2Digest(t testing.TB, pool *pgxpool.Pool, table, where, orderBy string) (int64, string) {
	t.Helper()
	query := fmt.Sprintf(
		"SELECT count(*), coalesce(md5(string_agg(to_jsonb(x)::text, '|' ORDER BY %s)), '') FROM %s x %s",
		orderBy, table, where)
	var n int64
	var sum string
	if err := pool.QueryRow(context.Background(), query).Scan(&n, &sum); err != nil {
		t.Fatalf("digest %s: %v", table, err)
	}
	return n, sum
}

func m2WaitDigestEqual(
	t testing.TB,
	timeout time.Duration,
	what string,
	spoke, hub *pgxpool.Pool,
	table, spokeWhere, hubWhere, orderBy string,
) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		sn, sm := m2Digest(t, spoke, table, spokeWhere, orderBy)
		hn, hm := m2Digest(t, hub, table, hubWhere, orderBy)
		if sn == hn && sm == hm {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s not converged after %s: spoke rows=%d md5=%s, hub rows=%d md5=%s",
				what, timeout, sn, sm, hn, hm)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func m2WaitFor(t testing.TB, timeout time.Duration, what string, cond func() (bool, error)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ok, err := cond()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: not done within %s", what, timeout)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func m2NewSpoke(t testing.TB, nodeID string, ddls ...string) *pgxpool.Pool {
	t.Helper()
	pool := testutil.NewMigratedDB(t, nodeID)
	for _, ddl := range ddls {
		m2Exec(t, pool, ddl)
	}
	m2Exec(t, pool,
		`INSERT INTO hs_node (node_id, node_group, status) VALUES ($1, 'store', 'needs_load')
		 ON CONFLICT (node_id) DO NOTHING`, nodeID)
	return pool
}

func m2RegisterNode(t testing.TB, hubPool *pgxpool.Pool, nodeID string) string {
	t.Helper()
	token, err := admin.RegisterNode(context.Background(), hubPool, nodeID, "store", rand.Reader)
	if err != nil {
		t.Fatalf("register node %s: %v", nodeID, err)
	}
	return token
}

func m2NodeStatus(t testing.TB, pool *pgxpool.Pool, nodeID string) string {
	t.Helper()
	return m2QueryString(t, pool, `SELECT status FROM hs_node WHERE node_id = $1`, nodeID)
}

func m2WaitNodeStatus(t testing.TB, pool *pgxpool.Pool, nodeID, want string, timeout time.Duration) {
	t.Helper()
	m2WaitFor(t, timeout, fmt.Sprintf("node %s status %s", nodeID, want), func() (bool, error) {
		var status string
		err := pool.QueryRow(context.Background(),
			`SELECT status FROM hs_node WHERE node_id = $1`, nodeID).Scan(&status)
		if err != nil {
			return false, err
		}
		return status == want, nil
	})
}

func m2WaitConfigVersion(t testing.TB, pool *pgxpool.Pool, want int64, timeout time.Duration) {
	t.Helper()
	m2WaitFor(t, timeout, fmt.Sprintf("config_version %d", want), func() (bool, error) {
		var v int64
		err := pool.QueryRow(context.Background(),
			`SELECT coalesce((SELECT value::bigint FROM hs_meta WHERE key = 'config_version'), 0)`).Scan(&v)
		if err != nil {
			return false, err
		}
		return v == want, nil
	})
}

func m2WaitCursorAcked(t testing.TB, hubPool *pgxpool.Pool, peer, channel string, want int64, timeout time.Duration) {
	t.Helper()
	m2WaitFor(t, timeout, fmt.Sprintf("hub cursor %s/%s acked_no=%d", peer, channel, want), func() (bool, error) {
		var acked int64
		err := hubPool.QueryRow(context.Background(),
			`SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = $2), 0)`,
			peer, channel).Scan(&acked)
		if err != nil {
			return false, err
		}
		return acked == want, nil
	})
}

func m2MaxCommitNo(t testing.TB, hubPool *pgxpool.Pool, channel string) int64 {
	t.Helper()
	return m2QueryInt(t, hubPool,
		`SELECT coalesce(max(commit_no), 0) FROM hs_txn WHERE channel = $1 AND commit_no IS NOT NULL`, channel)
}

func m2CounterMetric(t testing.TB, reg *prometheus.Registry, name, channel, result string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	var sum float64
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			labels := make(map[string]string)
			for _, lp := range m.GetLabel() {
				labels[lp.GetName()] = lp.GetValue()
			}
			if channel != "" && labels["channel"] != channel {
				continue
			}
			if result != "" && labels["result"] != result {
				continue
			}
			if c := m.GetCounter(); c != nil {
				sum += c.GetValue()
			}
		}
	}
	return sum
}

type m2Agent struct {
	nodeID   string
	token    string
	pool     *pgxpool.Pool
	Registry *prometheus.Registry
	Agent    *agent.Agent
	client   *http.Client
	cancel   context.CancelFunc
	done     chan error
	stopOnce sync.Once
}

func m2NewAgent(
	t testing.TB,
	hubURL, nodeID, token string,
	pool *pgxpool.Pool,
	mod func(*agent.Options),
) *m2Agent {
	t.Helper()
	reg := prometheus.NewRegistry()
	client, err := agent.NewHTTPClient("")
	if err != nil {
		t.Fatalf("agent HTTP client: %v", err)
	}
	o := agent.Options{
		NodeID:       nodeID,
		HubURL:       hubURL,
		Token:        token,
		HTTPClient:   client,
		Pool:         pool,
		Logger:       m2Logger(),
		Version:      "test",
		PollInterval: 100 * time.Millisecond,
		Registry:     reg,
	}
	if mod != nil {
		mod(&o)
	}
	ag, err := agent.New(o)
	if err != nil {
		client.CloseIdleConnections()
		t.Fatalf("agent.New: %v", err)
	}
	return &m2Agent{
		nodeID:   nodeID,
		token:    token,
		pool:     pool,
		Registry: reg,
		Agent:    ag,
		client:   client,
	}
}

func (m *m2Agent) start(t testing.TB) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	m.cancel = cancel
	m.done = done
	go func() { done <- m.Agent.Run(ctx) }()
	t.Cleanup(func() { m.stop(t) })
}

func (m *m2Agent) stop(t testing.TB) {
	t.Helper()
	m.stopOnce.Do(func() {
		if m.cancel != nil {
			m.cancel()
			select {
			case err := <-m.done:
				if err != nil {
					t.Errorf("agent %s.Run: %v", m.nodeID, err)
				}
			case <-time.After(20 * time.Second):
				t.Errorf("agent %s did not stop within 20s", m.nodeID)
			}
		}
		if m.client != nil {
			m.client.CloseIdleConnections()
		}
	})
}

func m2HTTP(
	t testing.TB,
	method, rawURL, token, nodeID string,
	headers map[string]string,
	body []byte,
) (int, http.Header, []byte) {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		rdr = strings.NewReader(string(body))
	}
	req, err := http.NewRequestWithContext(context.Background(), method, rawURL, rdr)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if nodeID != "" {
		req.Header.Set("X-Node-Id", nodeID)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, rawURL, err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s %s: %v", method, rawURL, err)
	}
	return resp.StatusCode, resp.Header, b
}

func m2ErrorCode(t testing.TB, body []byte) string {
	t.Helper()
	var envl wire.Envelope
	if err := json.Unmarshal(body, &envl); err != nil {
		t.Fatalf("decode error envelope %q: %v", body, err)
	}
	return envl.Error.Code
}

func m2HelloBody(t testing.TB, nodeID string) []byte {
	t.Helper()
	b, err := json.Marshal(wire.HelloRequest{
		NodeID:        nodeID,
		AgentVersion:  "test",
		SchemaVersion: 0,
		ConfigVersion: 0,
		Clock:         time.Now().UTC(),
		Lag:           map[string]wire.LagInfo{},
	})
	if err != nil {
		t.Fatalf("marshal hello: %v", err)
	}
	return b
}

func m2EnvPositiveInt(t testing.TB, key string, def int) int {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		t.Fatalf("%s=%q is not a positive integer", key, raw)
	}
	return n
}

// m2AssertNoDuplicateApplied checks that no peer/batch pair appears twice in
// hs_applied_batch.
func m2AssertNoDuplicateApplied(t testing.TB, pool *pgxpool.Pool) {
	t.Helper()
	dup := m2QueryInt(t, pool, `
		SELECT count(*) FROM (
			SELECT peer, batch_id FROM hs_applied_batch
			GROUP BY peer, batch_id HAVING count(*) > 1
		) d`)
	if dup != 0 {
		t.Fatalf("hs_applied_batch has %d duplicated (peer, batch_id) pairs", dup)
	}
}

// m2QueryAppliedCount returns hs_applied_batch rows for peer.
func m2AppliedCount(t testing.TB, pool *pgxpool.Pool, peer string) int64 {
	t.Helper()
	return m2QueryInt(t, pool, `SELECT count(*) FROM hs_applied_batch WHERE peer = $1`, peer)
}

// m2MustScanTime is a small helper for nullable timestamp assertions.
func m2LastSeen(t testing.TB, pool *pgxpool.Pool, nodeID string) *time.Time {
	t.Helper()
	var lastSeen *time.Time
	if err := pool.QueryRow(context.Background(),
		`SELECT last_seen FROM hs_node WHERE node_id = $1`, nodeID).Scan(&lastSeen); err != nil {
		t.Fatalf("query last_seen: %v", err)
	}
	return lastSeen
}
