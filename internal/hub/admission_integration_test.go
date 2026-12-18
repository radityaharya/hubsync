//go:build integration

package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/hub"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

type admissionHubEnv struct {
	hub  *testutil.Hub
	srv  *hub.Server
	pool *pgxpool.Pool
	reg  *prometheus.Registry
	fake *clock.Fake
}

// admissionStartHub starts a hub with an explicit ApplyWorkers value and an
// optional fake clock, mirroring testutil.StartHub without editing testutil.
func admissionStartHub(t *testing.T, workers int, fake *clock.Fake, mutate ...func(*hub.Options)) *admissionHubEnv {
	t.Helper()
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	if _, err := admin.RegisterNode(ctx, pool, "hub", "hub", nil); err != nil && !errors.Is(err, admin.ErrNodeExists) {
		t.Fatalf("register hub node: %v", err)
	}

	var clk clock.Clock = clock.Real{}
	if fake != nil {
		clk = fake
	}
	reg := prometheus.NewRegistry()
	opts := hub.Options{
		NodeID:       "hub",
		Pool:         pool,
		Clock:        clk,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		Version:      "test",
		Registry:     reg,
		ApplyWorkers: workers,
	}
	for _, m := range mutate {
		m(&opts)
	}
	srv, err := hub.New(opts)
	if err != nil {
		t.Fatalf("hub.New: %v", err)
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

	h := &testutil.Hub{
		URL:      "http://" + pubLn.Addr().String(),
		AdminURL: "http://" + admLn.Addr().String(),
		Pool:     pool,
		Server:   srv,
	}
	return &admissionHubEnv{hub: h, srv: srv, pool: pool, reg: reg, fake: fake}
}

func admissionExec(t *testing.T, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func admissionSeedSchema(t *testing.T, pool *pgxpool.Pool, tradingReserved, stocktakeReserved int) {
	t.Helper()
	admissionExec(t, pool, `CREATE TABLE IF NOT EXISTS public.sale (id bigint PRIMARY KEY, note text)`)
	admissionExec(t, pool, `CREATE TABLE IF NOT EXISTS public.stocktake_line (id bigint PRIMARY KEY, note text)`)
	admissionExec(t, pool, `INSERT INTO hs_channel (channel, priority, reserved_workers) VALUES
		('trading', 20, $1), ('stocktake', 90, $2)
		ON CONFLICT (channel) DO UPDATE
		SET priority = EXCLUDED.priority, reserved_workers = EXCLUDED.reserved_workers`,
		tradingReserved, stocktakeReserved)
	admissionExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES
		('public.sale', 'trading', 'row', ARRAY['id']),
		('public.stocktake_line', 'stocktake', 'row', ARRAY['id'])
		ON CONFLICT (table_name) DO NOTHING`)
	// D-037.1: the hub applies a pushed row only for a table routed store->hub.
	admissionExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group) VALUES
		('public.sale', 'store', 'hub'),
		('public.stocktake_line', 'store', 'hub')
		ON CONFLICT DO NOTHING`)
}

func admissionRegisterNode(t *testing.T, pool *pgxpool.Pool, nodeID, token string) {
	t.Helper()
	if err := admin.RegisterNodeWithToken(context.Background(), pool, nodeID, "store", token); err != nil {
		t.Fatalf("register node %s: %v", nodeID, err)
	}
	admissionExec(t, pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, nodeID)
}

func admissionBody(t *testing.T, node, channel, table string, id int64) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := wire.NewEncoder(&buf)
	hdr := wire.Header{
		BatchID:       uuid.New(),
		Node:          node,
		Channel:       channel,
		SchemaVersion: 1,
		FromNo:        0,
		ToNo:          1,
		TxnCount:      1,
		RowCount:      1,
	}
	if err := enc.WriteHeader(&hdr); err != nil {
		t.Fatalf("write header: %v", err)
	}
	pk := json.RawMessage(`{"id":` + admissionItoa(id) + `}`)
	row := json.RawMessage(`{"id":` + admissionItoa(id) + `,"note":"x"}`)
	if err := enc.WriteRow(&wire.Row{
		C:      1,
		Seq:    1,
		Origin: node,
		T:      table,
		Op:     "I",
		PK:     pk,
		Row:    row,
	}); err != nil {
		t.Fatalf("write row: %v", err)
	}
	if err := enc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	return buf.Bytes()
}

func admissionItoa(v int64) string {
	if v == 0 {
		return "0"
	}
	var digits [20]byte
	i := len(digits)
	for v > 0 {
		i--
		digits[i] = byte('0' + v%10)
		v /= 10
	}
	return string(digits[i:])
}

type admissionOutcome struct {
	status int
	env    wire.Envelope
	header http.Header
	raw    []byte
	result string
}

func admissionPostPush(ctx context.Context, client *http.Client, hubURL, token, node, channel string, body []byte) (*admissionOutcome, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		hubURL+"/v1/push?channel="+url.QueryEscape(channel), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Node-Id", node)
	req.Header.Set("Content-Type", "application/x-ndjson")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	out := &admissionOutcome{status: resp.StatusCode, header: resp.Header.Clone(), raw: raw}
	if resp.StatusCode == http.StatusOK {
		var parsed struct {
			Result string `json:"result"`
		}
		if err := json.Unmarshal(raw, &parsed); err != nil {
			return nil, err
		}
		out.result = parsed.Result
		return out, nil
	}
	if err := json.Unmarshal(raw, &out.env); err != nil {
		return out, nil
	}
	return out, nil
}

func admissionMetricValue(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	base := strings.TrimSuffix(name, "_total")
	for _, mf := range mfs {
		if mf.GetName() != name && mf.GetName() != base {
			continue
		}
		for _, m := range mf.GetMetric() {
			ok := true
			for lname, want := range labels {
				found := false
				for _, lp := range m.GetLabel() {
					if lp.GetName() == lname {
						found = true
						if lp.GetValue() != want {
							ok = false
						}
						break
					}
				}
				if !found {
					ok = false
				}
			}
			if !ok {
				continue
			}
			if m.GetCounter() != nil {
				return m.GetCounter().GetValue()
			}
			if m.GetGauge() != nil {
				return m.GetGauge().GetValue()
			}
		}
	}
	return 0
}

func admissionWaitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", desc)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func admissionWaitAgentsActive(t *testing.T, agents []*testutil.Agent) {
	t.Helper()
	admissionWaitFor(t, 10*time.Second, "agents active", func() bool {
		for _, a := range agents {
			resp, _, ok := a.Agent.LastHello()
			if !ok || resp.NodeStatus != "active" {
				return false
			}
		}
		return true
	})
	// Let the loop finish syncWorkers after the hello response is recorded.
	time.Sleep(30 * time.Millisecond)
}

func TestTCHAN2_StocktakeBacklogDoesNotStarveTrading(t *testing.T) {
	env := admissionStartHub(t, 4, nil)
	ctx := context.Background()
	admissionSeedSchema(t, env.pool, 2, 0)

	agents := testutil.StartAgents(t, env.hub, 4)
	for _, a := range agents {
		admissionSeedSchema(t, a.Pool, 2, 0)
		for _, table := range []string{"public.sale", "public.stocktake_line"} {
			if err := admin.NewCaptureInstaller(a.Pool).Install(ctx, table); err != nil {
				t.Fatalf("capture install %s: %v", table, err)
			}
		}
		admissionExec(t, env.pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, a.NodeID)
	}
	admissionWaitAgentsActive(t, agents)

	lockConn, err := pgx.Connect(ctx, testutil.DSN(t, env.pool))
	if err != nil {
		t.Fatalf("lock conn: %v", err)
	}
	defer func() { _ = lockConn.Close(context.Background()) }()
	if _, err := lockConn.Exec(ctx, `BEGIN`); err != nil {
		t.Fatalf("begin lock tx: %v", err)
	}
	if _, err := lockConn.Exec(ctx, `LOCK TABLE public.stocktake_line IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatalf("lock stocktake_line: %v", err)
	}
	locked := true
	unlock := func() {
		if !locked {
			return
		}
		locked = false
		if _, err := lockConn.Exec(context.Background(), `ROLLBACK`); err != nil {
			t.Errorf("rollback lock tx: %v", err)
		}
	}
	defer unlock()

	// Four agents push stocktake while the hub table is locked: at most two
	// shared slots (4 workers - 2 reserved for trading) can be admitted.
	for i, a := range agents {
		admissionExec(t, a.Pool, `INSERT INTO public.stocktake_line (id, note) VALUES ($1, 'scan')`, i+1)
	}

	admissionWaitFor(t, 20*time.Second, "stocktake saturation", func() bool {
		admitted := admissionMetricValue(t, env.reg, "hubsync_admission_total",
			map[string]string{"channel": "stocktake", "result": "admitted"})
		busy := admissionMetricValue(t, env.reg, "hubsync_admission_total",
			map[string]string{"channel": "stocktake", "result": "busy_pool"})
		inUse := admissionMetricValue(t, env.reg, "hubsync_apply_workers_in_use",
			map[string]string{"channel": "stocktake"})
		return admitted >= 2 && busy >= 1 && inUse >= 2
	})

	// A direct overflow push sees the 429 envelope with retry_after.
	const overflowToken = "admission-overflow-token-0123456789"
	admissionRegisterNode(t, env.pool, "store5", overflowToken)
	client := &http.Client{Timeout: 30 * time.Second}
	overflowBody := admissionBody(t, "store5", "stocktake", "public.stocktake_line", 99)
	res, err := admissionPostPush(ctx, client, env.hub.URL, overflowToken, "store5", "stocktake", overflowBody)
	if err != nil {
		t.Fatalf("overflow push: %v", err)
	}
	if res.status != http.StatusTooManyRequests {
		t.Fatalf("overflow status = %d, want 429 (body: %s)", res.status, res.raw)
	}
	if res.env.Error.Code != "channel_busy" {
		t.Fatalf("overflow code = %q, want channel_busy", res.env.Error.Code)
	}
	if res.env.Error.RetryAfterS != 2 {
		t.Fatalf("overflow retry_after_s = %d, want 2", res.env.Error.RetryAfterS)
	}
	if got := res.header.Get("Retry-After"); got != "2" {
		t.Fatalf("overflow Retry-After = %q, want 2", got)
	}

	// Trading has reserved workers and must be applied within 1s while the
	// stocktake backlog is still stuck.
	saleStart := time.Now()
	admissionExec(t, agents[0].Pool, `INSERT INTO public.sale (id, note) VALUES (1, 'sale')`)
	deadline := saleStart.Add(time.Second)
	for {
		var n int
		if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM public.sale WHERE id = 1`).Scan(&n); err != nil {
			t.Fatalf("count sale: %v", err)
		}
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("trading push not applied within 1s (elapsed %s)", time.Since(saleStart))
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Once the lock is released, all four stocktakes complete: the overflow
	// agents honoured 429 retry_after and no row was lost.
	unlock()
	admissionWaitFor(t, 20*time.Second, "all stocktake rows applied", func() bool {
		var n int
		if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM public.stocktake_line`).Scan(&n); err != nil {
			t.Fatalf("count stocktake_line: %v", err)
		}
		return n == len(agents)
	})
	var sales int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM public.sale`).Scan(&sales); err != nil {
		t.Fatalf("count sale: %v", err)
	}
	if sales != 1 {
		t.Fatalf("sale rows = %d, want 1", sales)
	}
}

func TestAdmission_ConfigRefreshPicksUpNewReservation(t *testing.T) {
	fake := &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)}
	env := admissionStartHub(t, 2, fake)
	ctx := context.Background()
	// stocktake keeps both workers reserved; trading has none initially.
	admissionSeedSchema(t, env.pool, 0, 2)

	const (
		token1 = "admission-refresh-token-store1"
		token2 = "admission-refresh-token-store2"
	)
	admissionRegisterNode(t, env.pool, "store1", token1)
	admissionRegisterNode(t, env.pool, "store2", token2)

	lockConn, err := pgx.Connect(ctx, testutil.DSN(t, env.pool))
	if err != nil {
		t.Fatalf("lock conn: %v", err)
	}
	defer func() { _ = lockConn.Close(context.Background()) }()
	if _, err := lockConn.Exec(ctx, `BEGIN`); err != nil {
		t.Fatalf("begin lock tx: %v", err)
	}
	if _, err := lockConn.Exec(ctx, `LOCK TABLE public.stocktake_line IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatalf("lock stocktake_line: %v", err)
	}
	unlocked := false
	unlock := func() {
		if unlocked {
			return
		}
		unlocked = true
		if _, err := lockConn.Exec(context.Background(), `ROLLBACK`); err != nil {
			t.Errorf("rollback lock tx: %v", err)
		}
	}
	defer unlock()

	client := &http.Client{Timeout: 30 * time.Second}
	stocktakeBody := admissionBody(t, "store1", "stocktake", "public.stocktake_line", 1)
	stocktakeDone := make(chan struct {
		res *admissionOutcome
		err error
	}, 1)
	go func() {
		r, err := admissionPostPush(ctx, client, env.hub.URL, token1, "store1", "stocktake", stocktakeBody)
		stocktakeDone <- struct {
			res *admissionOutcome
			err error
		}{r, err}
	}()

	admissionWaitFor(t, 10*time.Second, "stocktake holds one reserved worker", func() bool {
		return admissionMetricValue(t, env.reg, "hubsync_apply_workers_in_use",
			map[string]string{"channel": "stocktake"}) == 1
	})

	// With stocktake's 2 reservations covering both workers, trading has no
	// shared slot and is rejected.
	tradingBody := admissionBody(t, "store2", "trading", "public.sale", 1)
	res, err := admissionPostPush(ctx, client, env.hub.URL, token2, "store2", "trading", tradingBody)
	if err != nil {
		t.Fatalf("trading push before refresh: %v", err)
	}
	if res.status != http.StatusTooManyRequests {
		t.Fatalf("trading before refresh status = %d, want 429 (body: %s)", res.status, res.raw)
	}
	if res.env.Error.Code != "channel_busy" {
		t.Fatalf("trading before refresh code = %q, want channel_busy", res.env.Error.Code)
	}

	// Drop stocktake's reservation and advance past the 10s refresh interval.
	admissionExec(t, env.pool, `UPDATE hs_channel SET reserved_workers = 0 WHERE channel = 'stocktake'`)
	fake.Advance(10 * time.Second)

	res, err = admissionPostPush(ctx, client, env.hub.URL, token2, "store2", "trading", tradingBody)
	if err != nil {
		t.Fatalf("trading push after refresh: %v", err)
	}
	if res.status != http.StatusOK {
		t.Fatalf("trading after refresh status = %d, want 200 (body: %s)", res.status, res.raw)
	}
	if res.result != "applied" {
		t.Fatalf("trading after refresh result = %q, want applied", res.result)
	}

	unlock()
	select {
	case got := <-stocktakeDone:
		if got.err != nil {
			t.Fatalf("stocktake push: %v", got.err)
		}
		if got.res.status != http.StatusOK {
			t.Fatalf("stocktake status = %d, want 200 (body: %s)", got.res.status, got.res.raw)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("stocktake push did not finish after unlock")
	}
	admissionWaitFor(t, 10*time.Second, "stocktake row applied", func() bool {
		var n int
		if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM public.stocktake_line WHERE id = 1`).Scan(&n); err != nil {
			t.Fatalf("count stocktake_line: %v", err)
		}
		return n == 1
	})
}
