//go:build integration

package m3_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/hub"
	"hubsync/internal/syncconf"
	"hubsync/internal/testutil"
)

const (
	poisonConfig = `version: 1
channels:
  trading:
    priority: 10
  catalog:
    priority: 20
tables:
  public.sale:
    channel: trading
    capture: row
  public.product:
    channel: catalog
    capture: row
routes:
  - tables: [public.sale]
    flows: [hub->store]
  - tables: [public.product]
    flows: [hub->store]
`
	poisonSaleDDL    = `CREATE TABLE public.sale (id int PRIMARY KEY, name text NOT NULL)`
	poisonProductDDL = `CREATE TABLE public.product (id int PRIMARY KEY, name text NOT NULL)`
)

func m3Exec(t testing.TB, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func m3Count(t testing.TB, pool *pgxpool.Pool, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return n
}

func m3WaitFor(t testing.TB, timeout time.Duration, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if fn() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(40 * time.Millisecond)
	}
}

type m3ZeroRand struct{}

func (m3ZeroRand) Int64N(n int64) int64 { return 0 }

type m3PullCounter struct {
	mu     sync.Mutex
	counts map[string]int
}

func (c *m3PullCounter) inc(ch string) {
	c.mu.Lock()
	if c.counts == nil {
		c.counts = make(map[string]int)
	}
	c.counts[ch]++
	c.mu.Unlock()
}

func (c *m3PullCounter) get(ch string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counts[ch]
}

func m3StartHub(t *testing.T, maxAttempts int) *testutil.Hub {
	t.Helper()
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	if _, err := admin.RegisterNode(ctx, pool, "hub", "hub", nil); err != nil && !errors.Is(err, admin.ErrNodeExists) {
		t.Fatalf("register hub node: %v", err)
	}
	pubLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("hub public listen: %v", err)
	}
	admLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = pubLn.Close()
		t.Fatalf("hub admin listen: %v", err)
	}
	srv, err := hub.New(hub.Options{
		NodeID:      "hub",
		Pool:        pool,
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		Version:     "test",
		Registry:    prometheus.NewRegistry(),
		MaxAttempts: maxAttempts,
	})
	if err != nil {
		_ = pubLn.Close()
		_ = admLn.Close()
		t.Fatalf("hub.New: %v", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(runCtx, pubLn, admLn, nil) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("hub.Run: %v", err)
			}
		case <-time.After(15 * time.Second):
			t.Errorf("hub did not stop within 15s")
		}
		_ = pubLn.Close()
		_ = admLn.Close()
	})
	return &testutil.Hub{
		URL:      "http://" + pubLn.Addr().String(),
		AdminURL: "http://" + admLn.Addr().String(),
		Pool:     pool,
		Server:   srv,
	}
}

func m3PullProxy(t *testing.T, hubURL string) (string, *m3PullCounter) {
	t.Helper()
	target, err := url.Parse(hubURL)
	if err != nil {
		t.Fatalf("parse hub url: %v", err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	counter := &m3PullCounter{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/v1/pull" {
			counter.inc(r.URL.Query().Get("channel"))
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, counter
}

// m3StartPoisonEnv starts a hub (max_attempts 3), one agent with a fake clock
// and zero jitter behind a pull-counting proxy, syncs the two-channel config
// and installs hub capture.
func m3StartPoisonEnv(t *testing.T) (*testutil.Hub, *testutil.Agent, *clock.Fake, *m3PullCounter) {
	t.Helper()
	ctx := context.Background()
	h := m3StartHub(t, 3)
	proxyURL, counter := m3PullProxy(t, h.URL)
	agentHub := &testutil.Hub{URL: proxyURL, AdminURL: h.AdminURL, Pool: h.Pool, Server: h.Server}
	fake := &clock.Fake{T: time.Now().UTC()}
	agents := testutil.StartAgents(t, agentHub, 1,
		testutil.WithAgentClock(fake),
		testutil.WithAgentRand(m3ZeroRand{}),
		testutil.WithAgentPollInterval(100*time.Millisecond),
	)
	a := agents[0]

	f, err := syncconf.Parse([]byte(poisonConfig))
	if err != nil {
		t.Fatalf("parse sync config: %v", err)
	}
	desired := f.Normalize()
	tables := make([]string, 0, len(desired.Tables))
	short := make([]string, 0, len(desired.Tables))
	for _, tbl := range desired.Tables {
		tables = append(tables, tbl.Table)
		parts := strings.Split(tbl.Table, ".")
		short = append(short, parts[len(parts)-1])
	}
	for _, ddl := range []string{poisonSaleDDL, poisonProductDDL} {
		m3Exec(t, h.Pool, ddl)
		m3Exec(t, a.Pool, ddl)
	}
	res, err := admin.Apply(ctx, h.Pool, f, admin.ApplyOptions{Confirm: true})
	if err != nil {
		t.Fatalf("admin.Apply: %v", err)
	}
	m3Exec(t, h.Pool, `UPDATE hs_table SET pk_cols = ARRAY['id']`)

	m3WaitFor(t, 10*time.Second, "agent config version", func() bool {
		var v int64
		err := a.Pool.QueryRow(ctx,
			`SELECT coalesce((SELECT value::bigint FROM hs_meta WHERE key = 'config_version'), 0)`).Scan(&v)
		return err == nil && v == res.ConfigVersion
	})
	m3WaitFor(t, 10*time.Second, "agent capture triggers", func() bool {
		var n int64
		if err := a.Pool.QueryRow(ctx, `
			SELECT count(*) FROM pg_trigger tg
			JOIN pg_class c ON c.oid = tg.tgrelid
			JOIN pg_namespace ns ON ns.oid = c.relnamespace
			WHERE ns.nspname = 'public' AND c.relname = ANY($1::text[]) AND NOT tg.tgisinternal`,
			short).Scan(&n); err != nil {
			return false
		}
		return n >= int64(len(short)*2)
	})
	inst := admin.NewCaptureInstaller(a.Pool)
	for _, tbl := range tables {
		if err := inst.Remove(ctx, tbl); err != nil {
			t.Fatalf("remove agent capture %s: %v", tbl, err)
		}
	}
	m3Exec(t, h.Pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, a.NodeID)
	m3WaitFor(t, 10*time.Second, "agent active hello", func() bool {
		resp, _, ok := a.Agent.LastHello()
		return ok && resp.NodeStatus == "active"
	})
	hubInst := admin.NewCaptureInstaller(h.Pool)
	for _, tbl := range tables {
		if err := hubInst.Install(ctx, tbl); err != nil {
			t.Fatalf("install hub capture %s: %v", tbl, err)
		}
	}
	return h, a, fake, counter
}

func m3WaitBlocked(t *testing.T, h *testutil.Hub, peer, channel string) (uuid.UUID, int64) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var id uuid.UUID
		var toNo int64
		err := h.Pool.QueryRow(context.Background(),
			`SELECT batch_id, to_no FROM hs_batch
			 WHERE peer = $1 AND channel = $2 AND status = 'failed' AND attempts > 3
			 ORDER BY created_at DESC LIMIT 1`, peer, channel).Scan(&id, &toNo)
		if err == nil {
			return id, toNo
		}
		if time.Now().After(deadline) {
			var status string
			var attempts int
			_ = h.Pool.QueryRow(context.Background(),
				`SELECT status, attempts FROM hs_batch WHERE peer = $1 AND channel = $2
				 ORDER BY created_at DESC LIMIT 1`, peer, channel).Scan(&status, &attempts)
			t.Fatalf("batch not blocked within 20s (status=%q attempts=%d)", status, attempts)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func m3AssertStoppedPulling(t *testing.T, counter *m3PullCounter, channel string) {
	t.Helper()
	time.Sleep(150 * time.Millisecond)
	before := counter.get(channel)
	time.Sleep(500 * time.Millisecond)
	if after := counter.get(channel); after != before {
		t.Fatalf("%s kept pulling while blocked: %d -> %d", channel, before, after)
	}
}

func m3PoisonBatch(t *testing.T, h *testutil.Hub, peer, channel string) (uuid.UUID, string, int) {
	t.Helper()
	var id uuid.UUID
	var status string
	var attempts int
	if err := h.Pool.QueryRow(context.Background(),
		`SELECT batch_id, status, attempts FROM hs_batch
		 WHERE peer = $1 AND channel = $2 ORDER BY created_at DESC LIMIT 1`,
		peer, channel).Scan(&id, &status, &attempts); err != nil {
		t.Fatalf("query batch %s/%s: %v", peer, channel, err)
	}
	return id, status, attempts
}

func m3MaxCommit(t *testing.T, h *testutil.Hub, channel string) int64 {
	t.Helper()
	return m3Count(t, h.Pool,
		`SELECT coalesce(max(commit_no), 0) FROM hs_txn WHERE channel = $1 AND commit_no IS NOT NULL`, channel)
}
