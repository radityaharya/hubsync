//go:build integration

package agent_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	"hubsync/internal/agent"
	"hubsync/internal/clock"
	"hubsync/internal/hub"
	"hubsync/internal/syncconf"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

const (
	pullProductDDL = `CREATE TABLE public.product (id int PRIMARY KEY, name text NOT NULL)`
	pullPriceDDL   = `CREATE TABLE public.price (id int PRIMARY KEY, store_id text NOT NULL, amount int NOT NULL)`
)

func pullWaitFor(t *testing.T, timeout time.Duration, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if fn() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func pullCount(t *testing.T, p *pgxpool.Pool, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := p.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return n
}

func pullWaitAgentConfigAndTriggers(t *testing.T, p *pgxpool.Pool, tables []string, wantVersion int64) {
	t.Helper()
	pullWaitFor(t, 10*time.Second, "agent config version", func() bool {
		var v int64
		err := p.QueryRow(context.Background(),
			`SELECT coalesce((SELECT value::bigint FROM hs_meta WHERE key = 'config_version'), 0)`).Scan(&v)
		return err == nil && v == wantVersion
	})
	if len(tables) == 0 {
		return
	}
	// Wait until config sync has reconciled capture on every table (two
	// triggers per row-mode table); this proves the reconcile loop finished
	// before the test removes triggers from hub-owned spoke tables.
	pullWaitFor(t, 10*time.Second, "agent capture triggers installed", func() bool {
		var n int64
		if err := p.QueryRow(context.Background(), `
			SELECT count(*)
			FROM pg_trigger tg
			JOIN pg_class c ON c.oid = tg.tgrelid
			JOIN pg_namespace ns ON ns.oid = c.relnamespace
			WHERE ns.nspname = 'public'
			  AND c.relname = ANY($1::text[])
			  AND NOT tg.tgisinternal`, tables).Scan(&n); err != nil {
			return false
		}
		return n >= int64(len(tables)*2)
	})
}

func pullRemoveAgentTriggers(t *testing.T, p *pgxpool.Pool, tables []string) {
	t.Helper()
	inst := admin.NewCaptureInstaller(p)
	for _, table := range tables {
		if err := inst.Remove(context.Background(), table); err != nil {
			t.Fatalf("remove capture on %s: %v", table, err)
		}
	}
	var n int64
	if err := p.QueryRow(context.Background(), `
		SELECT count(*)
		FROM pg_trigger tg
		JOIN pg_class c ON c.oid = tg.tgrelid
		JOIN pg_namespace ns ON ns.oid = c.relnamespace
		WHERE ns.nspname = 'public'
		  AND c.relname = ANY($1::text[])
		  AND NOT tg.tgisinternal`, tables).Scan(&n); err != nil {
		t.Fatalf("count triggers: %v", err)
	}
	if n != 0 {
		t.Fatalf("spoke tables still have %d triggers, want 0", n)
	}
}

// startPullFullEnv starts a hub and n agents, creates the app tables on every
// node, applies config on the hub, lets agents sync config, removes capture
// from hub-owned spoke tables, activates the nodes, and installs capture on
// the hub tables.
func startPullFullEnv(t *testing.T, n int, configYAML string, ddls ...string) (*testutil.Hub, []*testutil.Agent, []string) {
	t.Helper()
	ctx := context.Background()
	f, err := syncconf.Parse([]byte(configYAML))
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

	h := testutil.StartHub(t)
	agents := testutil.StartAgents(t, h, n, testutil.WithAgentPollInterval(500*time.Millisecond))
	for _, ddl := range ddls {
		iExec(t, ctx, h.Pool, ddl)
		for _, a := range agents {
			iExec(t, ctx, a.Pool, ddl)
		}
	}
	res, err := admin.Apply(ctx, h.Pool, f, admin.ApplyOptions{Confirm: true})
	if err != nil {
		t.Fatalf("admin.Apply: %v", err)
	}
	iExec(t, ctx, h.Pool, `UPDATE hs_table SET pk_cols = ARRAY['id']`)

	for _, a := range agents {
		pullWaitAgentConfigAndTriggers(t, a.Pool, short, res.ConfigVersion)
		pullRemoveAgentTriggers(t, a.Pool, short)
	}
	for _, a := range agents {
		iExec(t, ctx, h.Pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, a.NodeID)
	}
	for _, a := range agents {
		a := a
		pullWaitFor(t, 10*time.Second, a.NodeID+" active hello", func() bool {
			resp, _, ok := a.Agent.LastHello()
			return ok && resp.NodeStatus == "active"
		})
	}

	hubInst := admin.NewCaptureInstaller(h.Pool)
	for _, table := range tables {
		if err := hubInst.Install(ctx, table); err != nil {
			t.Fatalf("install hub capture on %s: %v", table, err)
		}
	}
	return h, agents, tables
}

func pullDigest(t *testing.T, p *pgxpool.Pool, table, where string) (int64, string) {
	t.Helper()
	query := fmt.Sprintf(
		`SELECT count(*), coalesce(md5(string_agg(to_jsonb(x)::text, '|' ORDER BY id)), '') FROM public.%s x %s`,
		table, where)
	var n int64
	var sum string
	if err := p.QueryRow(context.Background(), query).Scan(&n, &sum); err != nil {
		t.Fatalf("digest %s: %v", table, err)
	}
	return n, sum
}

func pullWaitDigestEqual(t *testing.T, timeout time.Duration, what string, spoke *pgxpool.Pool, hub *pgxpool.Pool, table, hubWhere string, want int64) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		sn, sm := pullDigest(t, spoke, table, "")
		hn, hm := pullDigest(t, hub, table, hubWhere)
		if sn == want && hn == want && sm == hm {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s not converged: spoke rows=%d md5=%s, hub rows=%d md5=%s, want %d",
				what, sn, sm, hn, hm, want)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

const pullCatalogConfig = `version: 1
channels:
  catalog:
    priority: 10
    reserved_workers: 2
tables:
  public.product:
    channel: catalog
    capture: row
  public.price:
    channel: catalog
    capture: row
routes:
  - tables: [public.product]
    flows: [hub->store]
  - tables: [public.price]
    flows: [hub->store]
    filter: "o.row_data->>'store_id' = :target"
`

func TestTROUTE2_HubToStoreEndToEnd(t *testing.T) {
	h, agents, _ := startPullFullEnv(t, 2, pullCatalogConfig, pullProductDDL, pullPriceDDL)
	ctx := context.Background()
	store1, store2 := agents[0], agents[1]

	// Two captured hub transactions, five rows in the hub outbox.
	tx, err := h.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin product txn: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO public.product (id, name) VALUES (1, 'p1'), (2, 'p2')`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("insert products: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit products: %v", err)
	}
	tx2, err := h.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin price txn: %v", err)
	}
	if _, err := tx2.Exec(ctx,
		`INSERT INTO public.price (id, store_id, amount) VALUES
			(10, 'store1', 100), (11, 'store2', 200), (12, 'store1', 300)`); err != nil {
		_ = tx2.Rollback(ctx)
		t.Fatalf("insert prices: %v", err)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatalf("commit prices: %v", err)
	}

	pullWaitDigestEqual(t, 30*time.Second, "store1 product", store1.Pool, h.Pool, "product", "", 2)
	pullWaitDigestEqual(t, 30*time.Second, "store1 price", store1.Pool, h.Pool, "price", "WHERE store_id = 'store1'", 2)
	pullWaitDigestEqual(t, 30*time.Second, "store2 product", store2.Pool, h.Pool, "product", "", 2)
	pullWaitDigestEqual(t, 30*time.Second, "store2 price", store2.Pool, h.Pool, "price", "WHERE store_id = 'store2'", 1)

	// Only the routed prices landed on each spoke.
	if n := pullCount(t, store1.Pool, `SELECT count(*) FROM public.price`); n != 2 {
		t.Fatalf("store1 price rows = %d, want 2", n)
	}
	if n := pullCount(t, store1.Pool, `SELECT count(*) FROM public.price WHERE store_id <> 'store1'`); n != 0 {
		t.Fatalf("store1 has %d foreign prices", n)
	}
	if n := pullCount(t, store2.Pool, `SELECT count(*) FROM public.price WHERE store_id <> 'store2'`); n != 0 {
		t.Fatalf("store2 has %d foreign prices", n)
	}
	if n := pullCount(t, store2.Pool, `SELECT count(*) FROM public.price WHERE id = 11 AND amount = 200`); n != 1 {
		t.Fatalf("store2 missing its price row")
	}

	// Hub cursors acked and batches closed. The spoke commits the rows before
	// it sends POST /ack, so the data can be visible before the hub cursor moves.
	maxCommit := iQueryInt(t, ctx, h.Pool, `SELECT coalesce(max(commit_no), 0) FROM hs_txn WHERE channel = 'catalog'`)
	for _, node := range []string{store1.NodeID, store2.NodeID} {
		var acked int64
		deadline := time.Now().Add(30 * time.Second)
		for {
			acked = iQueryInt(t, ctx, h.Pool,
				`SELECT coalesce(max(acked_no), 0) FROM hs_cursor WHERE peer = $1 AND channel = 'catalog'`, node)
			if acked >= maxCommit || time.Now().After(deadline) {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if acked < maxCommit {
			t.Fatalf("hub cursor %s acked_no = %d after 30s, want >= %d", node, acked, maxCommit)
		}
		// Ack moves the cursor and closes the batch in one transaction.
		if open := pullCount(t, h.Pool,
			`SELECT count(*) FROM hs_batch WHERE peer = $1 AND channel = 'catalog' AND status <> 'acked'`, node); open != 0 {
			t.Fatalf("hub has %d unacked batches for %s", open, node)
		}
	}

	// No row echoed back: hub outbox still has exactly the 5 inserted rows and
	// the spoke outboxes (with no triggers for hub-owned tables) stay empty.
	time.Sleep(200 * time.Millisecond)
	if got := pullCount(t, h.Pool, `SELECT count(*) FROM hs_outbox`); got != 5 {
		t.Fatalf("hub hs_outbox rows = %d, want 5", got)
	}
	for _, a := range agents {
		if got := pullCount(t, a.Pool, `SELECT count(*) FROM hs_outbox`); got != 0 {
			t.Fatalf("%s hs_outbox rows = %d, want 0", a.NodeID, got)
		}
	}
}

func TestPull_RepeatAfterLostAck(t *testing.T) {
	ctx := context.Background()
	h := testutil.StartHub(t)
	const token = "pull-lost-ack-token-0123456789"
	if err := admin.RegisterNodeWithToken(ctx, h.Pool, "store1", "store", token); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	iExec(t, ctx, h.Pool, `UPDATE hs_node SET status = 'active' WHERE node_id = 'store1'`)
	iExec(t, ctx, h.Pool, `INSERT INTO hs_channel (channel, priority) VALUES ('catalog', 10)`)
	iExec(t, ctx, h.Pool, pullProductDDL)
	iExec(t, ctx, h.Pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.product', 'catalog', 'row', ARRAY['id'])`)
	iExec(t, ctx, h.Pool, `INSERT INTO hs_route (table_name, from_group, to_group)
		VALUES ('public.product', 'hub', 'store')`)
	if err := admin.NewCaptureInstaller(h.Pool).Install(ctx, "public.product"); err != nil {
		t.Fatalf("install hub capture: %v", err)
	}

	agentPool := testutil.NewMigratedDB(t, "store1")
	iExec(t, ctx, agentPool, pullProductDDL)
	iExec(t, ctx, agentPool, `INSERT INTO hs_channel (channel, priority) VALUES ('catalog', 10)`)
	iExec(t, ctx, agentPool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.product', 'catalog', 'row', ARRAY['id'])`)

	hubURL, err := url.Parse(h.URL)
	if err != nil {
		t.Fatalf("parse hub url: %v", err)
	}
	target := httputil.NewSingleHostReverseProxy(hubURL)
	var ackMu sync.Mutex
	var ackAttempts []struct {
		BatchID string `json:"batch_id"`
		Result  string `json:"result"`
	}
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/v1/ack" {
			body, err := io.ReadAll(r.Body)
			_ = r.Body.Close()
			if err != nil {
				wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "read ack"))
				return
			}
			var att struct {
				BatchID string `json:"batch_id"`
				Result  string `json:"result"`
			}
			_ = json.Unmarshal(body, &att)
			ackMu.Lock()
			n := len(ackAttempts)
			ackAttempts = append(ackAttempts, att)
			ackMu.Unlock()
			if n == 0 {
				// Drop the first ack before it reaches the hub.
				wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "ack lost"))
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			r.ContentLength = int64(len(body))
			target.ServeHTTP(w, r)
			return
		}
		target.ServeHTTP(w, r)
	}))
	t.Cleanup(proxy.Close)

	a, err := agent.New(agent.Options{
		NodeID:     "store1",
		HubURL:     proxy.URL,
		Token:      token,
		HTTPClient: &http.Client{},
		Pool:       agentPool,
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		Version:    "test",
		Registry:   prometheus.NewRegistry(),
	})
	if err != nil {
		t.Fatalf("agent.New: %v", err)
	}

	if _, err := h.Pool.Exec(ctx, `INSERT INTO public.product (id, name) VALUES (1, 'alpha')`); err != nil {
		t.Fatalf("insert hub product: %v", err)
	}

	applied, err := a.PullChannel(ctx, "catalog")
	if err == nil {
		t.Fatal("first PullChannel error = nil, want lost-ack error")
	}
	if !errors.Is(err, wire.ErrUnavailable) {
		t.Errorf("first PullChannel error = %v, want ErrUnavailable", err)
	}
	if applied != 0 {
		t.Errorf("first applied = %d, want 0", applied)
	}
	if n := pullCount(t, agentPool, `SELECT count(*) FROM public.product WHERE id = 1 AND name = 'alpha'`); n != 1 {
		t.Fatalf("spoke row after first pull = %d, want 1 (apply committed before lost ack)", n)
	}
	if n := pullCount(t, h.Pool, `SELECT count(*) FROM hs_batch WHERE peer = 'store1' AND status = 'acked'`); n != 0 {
		t.Fatalf("hub acked batches after lost ack = %d, want 0", n)
	}
	if n := pullCount(t, h.Pool, `SELECT count(*) FROM hs_cursor WHERE peer = 'store1' AND channel = 'catalog' AND acked_no > 0`); n != 0 {
		t.Fatalf("hub cursor advanced despite lost ack")
	}

	applied, err = a.PullChannel(ctx, "catalog")
	if err != nil {
		t.Fatalf("second PullChannel: %v", err)
	}
	if applied != 1 {
		t.Errorf("second applied = %d, want 1", applied)
	}
	if n := pullCount(t, agentPool, `SELECT count(*) FROM public.product`); n != 1 {
		t.Fatalf("spoke product rows after retry = %d, want 1", n)
	}
	if n := pullCount(t, agentPool, `SELECT count(*) FROM hs_applied_batch WHERE peer = 'hub'`); n != 1 {
		t.Fatalf("spoke hs_applied_batch rows = %d, want 1", n)
	}
	if n := pullCount(t, h.Pool, `SELECT count(*) FROM hs_batch WHERE peer = 'store1' AND status = 'acked'`); n != 1 {
		t.Fatalf("hub acked batches after retry = %d, want 1", n)
	}
	if n := pullCount(t, h.Pool, `SELECT count(*) FROM hs_cursor WHERE peer = 'store1' AND channel = 'catalog' AND acked_no > 0`); n != 1 {
		t.Fatalf("hub cursor did not advance after retry")
	}
	ackMu.Lock()
	gotAttempts := append([]struct {
		BatchID string `json:"batch_id"`
		Result  string `json:"result"`
	}(nil), ackAttempts...)
	ackMu.Unlock()
	if len(gotAttempts) != 2 {
		t.Fatalf("ack attempts = %d, want 2: %+v", len(gotAttempts), gotAttempts)
	}
	if gotAttempts[0].Result != "applied" || gotAttempts[1].Result != "duplicate" {
		t.Fatalf("ack results = %q,%q, want applied,duplicate", gotAttempts[0].Result, gotAttempts[1].Result)
	}
	if gotAttempts[0].BatchID != gotAttempts[1].BatchID {
		t.Fatalf("ack batch ids differ: %q vs %q", gotAttempts[0].BatchID, gotAttempts[1].BatchID)
	}
}

const pullOrderConfig = `version: 1
channels:
  catalog:
    priority: 10
    max_rows: 2
tables:
  public.product:
    channel: catalog
    capture: row
routes:
  - tables: [public.product]
    flows: [hub->store]
`

func TestPull_OrderPreservedAcrossBatches(t *testing.T) {
	h, agents, _ := startPullFullEnv(t, 1, pullOrderConfig, pullProductDDL)
	a := agents[0]
	ctx := context.Background()

	const txCount = 12
	for i := 0; i < txCount; i++ {
		id := (i % 3) + 1
		name := fmt.Sprintf("v%d", i)
		if _, err := h.Pool.Exec(ctx,
			`INSERT INTO public.product (id, name) VALUES ($1, $2)
			 ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name`, id, name); err != nil {
			t.Fatalf("upsert tx %d: %v", i, err)
		}
	}

	pullWaitDigestEqual(t, 30*time.Second, "store1 product", a.Pool, h.Pool, "product", "", 3)
	for id, want := range map[int]string{1: "v9", 2: "v10", 3: "v11"} {
		var got string
		if err := a.Pool.QueryRow(ctx, `SELECT name FROM public.product WHERE id = $1`, id).Scan(&got); err != nil {
			t.Fatalf("read spoke product %d: %v", id, err)
		}
		if got != want {
			t.Errorf("spoke product %d name = %q, want %q (per-key last write wins in order)", id, got, want)
		}
	}

	// The spoke commits the applied rows before it posts /ack, so matching
	// data can be visible while the last hub batch is still sent. Wait for the
	// hub cursor to acknowledge every catalog commit before counting batches.
	maxCommit := iQueryInt(t, ctx, h.Pool, `SELECT coalesce(max(commit_no), 0) FROM hs_txn WHERE channel = 'catalog'`)
	if maxCommit == 0 {
		t.Fatal("hub has no catalog commit numbers")
	}
	pullWaitFor(t, 30*time.Second, "hub catalog cursor acked", func() bool {
		acked := pullCount(t, h.Pool,
			`SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = 'catalog'), 0)`, a.NodeID)
		return acked >= maxCommit
	})

	// With max_rows=2 and one row per transaction, 12 txns must span at least
	// six batches (concurrent pulls can make more if they catch a boundary).
	batches := pullCount(t, h.Pool,
		`SELECT count(*) FROM hs_batch WHERE peer = $1 AND channel = 'catalog' AND status = 'acked'`, a.NodeID)
	if batches < 6 {
		t.Errorf("acked batches = %d, want >= 6 (max_rows=2 across 12 txns)", batches)
	}
	if got := pullCount(t, h.Pool, `SELECT count(*) FROM hs_outbox`); got != txCount {
		t.Errorf("hub hs_outbox rows = %d, want %d", got, txCount)
	}
	if got := pullCount(t, a.Pool, `SELECT count(*) FROM hs_outbox`); got != 0 {
		t.Errorf("spoke hs_outbox rows = %d, want 0", got)
	}
}

type zeroRand struct{}

func (zeroRand) Int64N(n int64) int64 { return 0 }

type pullChannelCounter struct {
	mu     sync.Mutex
	counts map[string]int
}

func (c *pullChannelCounter) inc(channel string) {
	c.mu.Lock()
	if c.counts == nil {
		c.counts = make(map[string]int)
	}
	c.counts[channel]++
	c.mu.Unlock()
}

func (c *pullChannelCounter) get(channel string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counts[channel]
}

// startHubWithMaxAttempts starts an in-process hub whose outbox uses the
// given max_attempts. testutil.StartHub does not expose hub.Options.
func startHubWithMaxAttempts(t *testing.T, maxAttempts int) *testutil.Hub {
	t.Helper()
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	if err := admin.RegisterNodeWithToken(ctx, pool, "hub", "hub", "hub-never-auth-token-0123456789"); err != nil && !errors.Is(err, admin.ErrNodeExists) {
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

func startPullCountProxy(t *testing.T, hubURL string) (string, *pullChannelCounter) {
	t.Helper()
	target, err := url.Parse(hubURL)
	if err != nil {
		t.Fatalf("parse hub url: %v", err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	counter := &pullChannelCounter{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/v1/pull" {
			counter.inc(r.URL.Query().Get("channel"))
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, counter
}

const poisonConfig = `version: 1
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

const (
	poisonSaleDDL    = `CREATE TABLE public.sale (id int PRIMARY KEY, name text NOT NULL)`
	poisonProductDDL = `CREATE TABLE public.product (id int PRIMARY KEY, name text NOT NULL)`
)

// startPoisonEnv starts a hub (max_attempts 3), one spoke agent with a fake
// clock (zero jitter) behind a pull-counting proxy, syncs the two-channel
// config and installs hub capture. The returned counter counts /v1/pull
// requests per channel.
func startPoisonEnv(t *testing.T) (*testutil.Hub, *testutil.Agent, *clock.Fake, *pullChannelCounter) {
	t.Helper()
	ctx := context.Background()
	h := startHubWithMaxAttempts(t, 3)
	proxyURL, counter := startPullCountProxy(t, h.URL)
	agentHub := &testutil.Hub{URL: proxyURL, AdminURL: h.AdminURL, Pool: h.Pool, Server: h.Server}
	fake := &clock.Fake{T: time.Now().UTC()}
	agents := testutil.StartAgents(t, agentHub, 1,
		testutil.WithAgentClock(fake),
		testutil.WithAgentRand(zeroRand{}),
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
		iExec(t, ctx, h.Pool, ddl)
		iExec(t, ctx, a.Pool, ddl)
	}
	res, err := admin.Apply(ctx, h.Pool, f, admin.ApplyOptions{Confirm: true})
	if err != nil {
		t.Fatalf("admin.Apply: %v", err)
	}
	iExec(t, ctx, h.Pool, `UPDATE hs_table SET pk_cols = ARRAY['id']`)
	pullWaitAgentConfigAndTriggers(t, a.Pool, short, res.ConfigVersion)
	pullRemoveAgentTriggers(t, a.Pool, short)
	iExec(t, ctx, h.Pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, a.NodeID)
	pullWaitFor(t, 10*time.Second, "agent active hello", func() bool {
		resp, _, ok := a.Agent.LastHello()
		return ok && resp.NodeStatus == "active"
	})
	hubInst := admin.NewCaptureInstaller(h.Pool)
	for _, table := range tables {
		if err := hubInst.Install(ctx, table); err != nil {
			t.Fatalf("install hub capture on %s: %v", table, err)
		}
	}
	return h, a, fake, counter
}

func poisonBatchState(t *testing.T, pool *pgxpool.Pool, peer, channel string) (uuid.UUID, string, int, int64) {
	t.Helper()
	var id uuid.UUID
	var status string
	var attempts int
	var toNo int64
	if err := pool.QueryRow(context.Background(),
		`SELECT batch_id, status, attempts, to_no FROM hs_batch
		 WHERE peer = $1 AND channel = $2 ORDER BY created_at DESC LIMIT 1`,
		peer, channel).Scan(&id, &status, &attempts, &toNo); err != nil {
		t.Fatalf("query poison batch: %v", err)
	}
	return id, status, attempts, toNo
}

func waitPoisonBlocked(t *testing.T, pool *pgxpool.Pool, peer, channel string) (uuid.UUID, int64) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var id uuid.UUID
		var status string
		var attempts int
		var toNo int64
		err := pool.QueryRow(context.Background(),
			`SELECT batch_id, status, attempts, to_no FROM hs_batch
			 WHERE peer = $1 AND channel = $2 AND status = 'failed' AND attempts > 3
			 ORDER BY created_at DESC LIMIT 1`,
			peer, channel).Scan(&id, &status, &attempts, &toNo)
		if err == nil {
			return id, toNo
		}
		if time.Now().After(deadline) {
			_, st, at, _ := poisonBatchState(t, pool, peer, channel)
			t.Fatalf("batch not blocked after max attempts within 20s (status=%q attempts=%d)", st, at)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestTAPPLY5_PullPoisonBlocksChannelAfterMaxAttempts(t *testing.T) {
	ctx := context.Background()
	h, a, _, counter := startPoisonEnv(t)
	iExec(t, ctx, a.Pool, `ALTER TABLE public.product ADD CONSTRAINT poison_check CHECK (id <> 666)`)

	// A transaction that violates the spoke's CHECK is poison for catalog.
	iExec(t, ctx, h.Pool, `INSERT INTO public.product (id, name) VALUES (666, 'poison')`)
	batchID, _ := waitPoisonBlocked(t, h.Pool, a.NodeID, "catalog")

	id, status, attempts, _ := poisonBatchState(t, h.Pool, a.NodeID, "catalog")
	if id != batchID || status != "failed" || attempts != 4 {
		t.Fatalf("poison batch = %s/%q/attempts %d, want %s/failed/4", id, status, attempts, batchID)
	}
	if n := pullCount(t, a.Pool, `SELECT count(*) FROM public.product WHERE id = 666`); n != 0 {
		t.Fatalf("poison row present on spoke: %d", n)
	}
	// The spoke blocked the catalog channel: no more pulls once the blocked
	// ack has been processed.
	time.Sleep(150 * time.Millisecond)
	before := counter.get("catalog")
	time.Sleep(500 * time.Millisecond)
	if after := counter.get("catalog"); after != before {
		t.Fatalf("blocked catalog kept pulling: pulls %d -> %d", before, after)
	}

	// T-CHAN-1: another channel keeps flowing while catalog is blocked.
	iExec(t, ctx, h.Pool, `INSERT INTO public.sale (id, name) VALUES (1, 's1'), (2, 's2')`)
	pullWaitFor(t, 10*time.Second, "trading flows while catalog blocked", func() bool {
		return pullCount(t, a.Pool, `SELECT count(*) FROM public.sale`) == 2
	})
	if got := pullCount(t, a.Pool, `SELECT count(*) FROM public.sale WHERE id = 1 AND name = 's1'`); got != 1 {
		t.Fatalf("spoke sale row id=1 name=s1 = %d, want 1", got)
	}
	// catalog is still blocked and untouched by trading.
	if got := pullCount(t, h.Pool, `SELECT count(*) FROM hs_batch WHERE peer = $1 AND channel = 'catalog' AND status = 'failed'`, a.NodeID); got != 1 {
		t.Fatalf("failed catalog batches = %d, want 1", got)
	}
	if got := pullCount(t, a.Pool, `SELECT count(*) FROM public.product`); got != 0 {
		t.Fatalf("spoke product rows = %d, want 0", got)
	}
}

func TestTAPPLY5_AdminRetryUnblocks(t *testing.T) {
	ctx := context.Background()
	h, a, fake, _ := startPoisonEnv(t)
	iExec(t, ctx, a.Pool, `ALTER TABLE public.product ADD CONSTRAINT poison_check CHECK (id <> 666)`)

	// Poison transaction: two rows, the whole transaction fails.
	iExec(t, ctx, h.Pool,
		`INSERT INTO public.product (id, name) VALUES (666, 'poison'), (670, 'same_txn')`)
	batchID, _ := waitPoisonBlocked(t, h.Pool, a.NodeID, "catalog")

	// Later catalog transactions wait behind the open failed batch.
	iExec(t, ctx, h.Pool, `INSERT INTO public.product (id, name) VALUES (700, 'a')`)
	iExec(t, ctx, h.Pool, `UPDATE public.product SET name = 'b' WHERE id = 700`)
	iExec(t, ctx, h.Pool, `UPDATE public.product SET name = 'c' WHERE id = 700`)

	// Operator drops the constraint and retries the failed batch.
	iExec(t, ctx, a.Pool, `ALTER TABLE public.product DROP CONSTRAINT poison_check`)
	if err := admin.RetryBatch(ctx, h.Pool, batchID, "tester"); err != nil {
		t.Fatalf("RetryBatch: %v", err)
	}
	id, status, attempts, _ := poisonBatchState(t, h.Pool, a.NodeID, "catalog")
	if id != batchID || status != "ready" || attempts != 0 {
		t.Fatalf("batch after retry = %s/%q/attempts %d, want ready/0", id, status, attempts)
	}

	// The agent re-checks 5 minutes after the blocked response.
	fake.Advance(5*time.Minute + time.Second)
	pullWaitFor(t, 15*time.Second, "catalog flows after retry", func() bool {
		return pullCount(t, a.Pool, `SELECT count(*) FROM public.product`) == 3
	})
	var name string
	if err := a.Pool.QueryRow(ctx, `SELECT name FROM public.product WHERE id = 700`).Scan(&name); err != nil {
		t.Fatalf("read product 700: %v", err)
	}
	if name != "c" {
		t.Fatalf("product 700 name = %q, want c (arrived in commit order)", name)
	}
	if got := pullCount(t, a.Pool, `SELECT count(*) FROM public.product WHERE id = 666 AND name = 'poison'`); got != 1 {
		t.Fatalf("poison row not applied after retry")
	}
	if got := pullCount(t, a.Pool, `SELECT count(*) FROM public.product WHERE id = 670 AND name = 'same_txn'`); got != 1 {
		t.Fatalf("other row of poison transaction not applied after retry")
	}
	// Cursor advanced and no open batch remains. The agent commits the apply
	// and only then posts the ack, so the data can be visible on the spoke a
	// moment before the hub marks the batch acked: wait for the ack.
	pullWaitFor(t, 10*time.Second, "no open catalog batch after retry", func() bool {
		return pullCount(t, h.Pool, `SELECT count(*) FROM hs_batch WHERE peer = $1 AND channel = 'catalog' AND status <> 'acked'`, a.NodeID) == 0
	})
	maxCommit := iQueryInt(t, ctx, h.Pool,
		`SELECT coalesce(max(commit_no), 0) FROM hs_txn WHERE channel = 'catalog'`)
	// The agent commits the apply and only then posts the ack, so the row can
	// be visible on the spoke a moment before the hub advances the cursor.
	pullWaitFor(t, 10*time.Second, "hub catalog cursor reaches the last commit", func() bool {
		return iQueryInt(t, ctx, h.Pool,
			`SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = 'catalog'), 0)`, a.NodeID) >= maxCommit
	})
}

func TestTAPPLY5_AdminSkipUnblocks(t *testing.T) {
	ctx := context.Background()
	h, a, fake, _ := startPoisonEnv(t)
	iExec(t, ctx, a.Pool, `ALTER TABLE public.product ADD CONSTRAINT poison_check CHECK (id <> 666)`)

	iExec(t, ctx, h.Pool, `INSERT INTO public.product (id, name) VALUES (666, 'poison')`)
	batchID, poisonToNo := waitPoisonBlocked(t, h.Pool, a.NodeID, "catalog")
	iExec(t, ctx, h.Pool, `INSERT INTO public.product (id, name) VALUES (800, 'kept')`)

	if err := admin.SkipBatch(ctx, h.Pool, batchID, "tester"); err != nil {
		t.Fatalf("SkipBatch: %v", err)
	}
	id, status, _, _ := poisonBatchState(t, h.Pool, a.NodeID, "catalog")
	if id == batchID && status == "failed" {
		t.Fatalf("skipped batch still failed")
	}
	if got := pullCount(t, h.Pool,
		`SELECT count(*) FROM hs_batch WHERE batch_id = $1 AND status = 'acked'`, batchID); got != 1 {
		t.Fatalf("skipped batch not acked")
	}
	if got := pullCount(t, h.Pool,
		`SELECT count(*) FROM hs_cursor WHERE peer = $1 AND channel = 'catalog' AND acked_no >= $2`, a.NodeID, poisonToNo); got != 1 {
		t.Fatalf("cursor did not advance past skipped batch to_no %d", poisonToNo)
	}

	fake.Advance(5*time.Minute + time.Second)
	pullWaitFor(t, 15*time.Second, "next catalog batch flows after skip", func() bool {
		return pullCount(t, a.Pool, `SELECT count(*) FROM public.product WHERE id = 800 AND name = 'kept'`) == 1
	})
	if got := pullCount(t, a.Pool, `SELECT count(*) FROM public.product WHERE id = 666`); got != 0 {
		t.Fatalf("skipped poison row present on spoke: %d", got)
	}
	if got := pullCount(t, a.Pool, `SELECT count(*) FROM public.product`); got != 1 {
		t.Fatalf("spoke product rows = %d, want 1 (skipped data absent)", got)
	}
	maxCommit := iQueryInt(t, ctx, h.Pool,
		`SELECT coalesce(max(commit_no), 0) FROM hs_txn WHERE channel = 'catalog'`)
	// The agent commits the apply and only then posts the ack, so the row can
	// be visible on the spoke a moment before the hub advances the cursor.
	pullWaitFor(t, 10*time.Second, "hub catalog cursor reaches the last commit", func() bool {
		return iQueryInt(t, ctx, h.Pool,
			`SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = 'catalog'), 0)`, a.NodeID) >= maxCommit
	})
}
