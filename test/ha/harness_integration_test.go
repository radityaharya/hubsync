//go:build integration

package ha

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/agent"
	"hubsync/internal/clock"
	"hubsync/internal/db"
	"hubsync/internal/hub"
	"hubsync/internal/testutil"
	"hubsync/internal/verify"
	"hubsync/internal/wire"
)

const haTriggerCountSQL = `SELECT count(*)
  FROM pg_trigger tg
  JOIN pg_class c ON c.oid = tg.tgrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = 'public'
   AND NOT tg.tgisinternal
   AND tg.tgname IN ('hs_cap_row', 'hs_cap_ins', 'hs_cap_upd', 'hs_cap_del', 'hs_no_truncate')`

// haWaitFor polls cond until it returns ok or timeout. Errors and details are
// kept as the failure message; transient connection errors during failover are
// expected and retried.
func haWaitFor(t testing.TB, timeout time.Duration, what string, cond func(context.Context) (bool, string, error)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	var last string
	for {
		ok, detail, err := cond(ctx)
		if err == nil && ok {
			return
		}
		if err != nil {
			last = err.Error()
		} else {
			last = detail
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s: not done within %s: %s", what, timeout, last)
		case <-ticker.C:
		}
	}
}

func (p *haPair) hubPublicAddr() string {
	return fmt.Sprintf("127.0.0.1:%d", p.basePort+2)
}

func (p *haPair) hubAdminAddr() string {
	return fmt.Sprintf("127.0.0.1:%d", p.basePort+3)
}

func (p *haPair) hubURL() string {
	return "http://" + p.hubPublicAddr()
}

type haHub struct {
	url      string
	adminURL string
	pool     *pgxpool.Pool

	mu      sync.Mutex
	cancel  context.CancelFunc
	done    chan error
	pub     net.Listener
	adm     net.Listener
	stopped bool
}

func haListen(addr string) (net.Listener, error) {
	var lastErr error
	// The previous hub on this address may still be draining streams after
	// stop (hub push/pull watchdogs), so keep retrying for up to a minute.
	for i := 0; i < 1200; i++ {
		ln, err := net.Listen("tcp", addr)
		if err == nil {
			return ln, nil
		}
		lastErr = err
		time.Sleep(50 * time.Millisecond)
	}
	return nil, fmt.Errorf("listen %s: %w", addr, lastErr)
}

// startHAHub starts an in-process stateless hub against dsn on the pair's
// fixed public and admin addresses. The hub process is restarted on the same
// addresses after failover so agents keep the same URL.
func startHAHub(t testing.TB, dsn string, pubAddr, admAddr string) *haHub {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pool, err := db.NewPool(ctx, dsn, db.PoolOptions{MaxConns: 48, Logger: haDiscardLogger()})
	if err != nil {
		t.Fatalf("hub pool: %v", err)
	}
	if err := db.Migrate(ctx, pool, "up"); err != nil {
		pool.Close()
		t.Fatalf("hub migrate: %v", err)
	}
	if _, err := admin.RegisterNode(ctx, pool, "hub", "hub", nil); err != nil && !errors.Is(err, admin.ErrNodeExists) {
		pool.Close()
		t.Fatalf("register hub node: %v", err)
	}
	pub, err := haListen(pubAddr)
	if err != nil {
		pool.Close()
		t.Fatalf("hub public %s: %v", pubAddr, err)
	}
	adm, err := haListen(admAddr)
	if err != nil {
		_ = pub.Close()
		pool.Close()
		t.Fatalf("hub admin %s: %v", admAddr, err)
	}
	srv, err := hub.New(hub.Options{
		NodeID:   "hub",
		Pool:     pool,
		Clock:    clock.Real{},
		Logger:   haDiscardLogger(),
		Version:  "ha-test",
		Registry: prometheus.NewRegistry(),
	})
	if err != nil {
		_ = pub.Close()
		_ = adm.Close()
		pool.Close()
		t.Fatalf("hub.New: %v", err)
	}
	runCtx, runCancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(runCtx, pub, adm, nil) }()
	h := &haHub{
		url:      "http://" + pub.Addr().String(),
		adminURL: "http://" + adm.Addr().String(),
		pool:     pool,
		cancel:   runCancel,
		done:     done,
		pub:      pub,
		adm:      adm,
	}
	client := &http.Client{Timeout: 5 * time.Second}
	haWaitFor(t, 2*time.Minute, "hub readyz", func(ctx context.Context) (bool, string, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.adminURL+"/readyz", nil)
		if err != nil {
			return false, "", err
		}
		resp, err := client.Do(req)
		if err != nil {
			return false, err.Error(), nil
		}
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			return true, "", nil
		}
		return false, fmt.Sprintf("status %d", resp.StatusCode), nil
	})
	t.Cleanup(func() { h.stop(t) })
	return h
}

func (h *haHub) stop(t testing.TB) {
	t.Helper()
	h.mu.Lock()
	if h.stopped {
		h.mu.Unlock()
		return
	}
	h.stopped = true
	cancel, done, pub, adm, pool := h.cancel, h.done, h.pub, h.adm, h.pool
	h.mu.Unlock()

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("hub.Run: %v", err)
		}
	case <-time.After(25 * time.Second):
		t.Errorf("hub did not stop within 25s")
	}
	_ = pub.Close()
	_ = adm.Close()
	pool.Close()
}

// haRand keeps agent backoff short but not zero, so recovery after the hub
// restart is fast without spinning during the outage.
type haRand struct{}

func (haRand) Int64N(n int64) int64 {
	if n <= 1 {
		return 0
	}
	const short = int64(100 * time.Millisecond)
	if n > short {
		return short / 2
	}
	return n / 2
}

type haSpoke struct {
	nodeID string
	token  string
	pool   *pgxpool.Pool

	ag       *agent.Agent
	client   *http.Client
	cancel   context.CancelFunc
	done     chan error
	stopOnce sync.Once
}

func newHASpoke(t testing.TB, nodeID, token string) *haSpoke {
	t.Helper()
	pool := testutil.NewMigratedDB(t, nodeID)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for _, ddl := range haSchemaDDL {
		if _, err := pool.Exec(ctx, ddl); err != nil {
			t.Fatalf("create spoke %s schema: %v", nodeID, err)
		}
	}
	if err := admin.Init(ctx, pool, admin.InitOptions{NodeID: nodeID, NodeGroup: "store"}); err != nil {
		t.Fatalf("admin init spoke %s: %v", nodeID, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, nodeID); err != nil {
		t.Fatalf("activate spoke %s locally: %v", nodeID, err)
	}
	return &haSpoke{nodeID: nodeID, token: token, pool: pool}
}

func (s *haSpoke) start(t testing.TB, hubURL string) {
	t.Helper()
	client, err := agent.NewHTTPClient("")
	if err != nil {
		t.Fatalf("agent HTTP client: %v", err)
	}
	ag, err := agent.New(agent.Options{
		NodeID:              s.nodeID,
		HubURL:              hubURL,
		Token:               s.token,
		HTTPClient:          client,
		Pool:                s.pool,
		Clock:               clock.Real{},
		Rand:                haRand{},
		Logger:              haDiscardLogger(),
		Version:             "ha-test",
		PollInterval:        100 * time.Millisecond,
		Registry:            prometheus.NewRegistry(),
		MaxParallelChannels: 2,
	})
	if err != nil {
		client.CloseIdleConnections()
		t.Fatalf("agent.New %s: %v", s.nodeID, err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ag.Run(runCtx) }()
	s.ag = ag
	s.client = client
	s.cancel = cancel
	s.done = done
	t.Cleanup(func() { s.stop(t) })
}

func (s *haSpoke) stop(t testing.TB) {
	t.Helper()
	s.stopOnce.Do(func() {
		if s.cancel == nil {
			return
		}
		s.cancel()
		select {
		case err := <-s.done:
			if err != nil {
				t.Errorf("agent %s.Run: %v", s.nodeID, err)
			}
		case <-time.After(20 * time.Second):
			t.Errorf("agent %s did not stop within 20s", s.nodeID)
		}
		if s.client != nil {
			s.client.CloseIdleConnections()
		}
	})
}

func (s *haSpoke) lastHello() (wire.HelloResponse, time.Time, bool) {
	if s.ag == nil {
		return wire.HelloResponse{}, time.Time{}, false
	}
	return s.ag.LastHello()
}

// waitSpokesConfigured waits until both agents have said hello as active,
// synced the sync config and installed their capture triggers.
func waitSpokesConfigured(t testing.TB, hubPool *pgxpool.Pool, spokes []*haSpoke, timeout time.Duration) {
	t.Helper()
	haWaitFor(t, timeout, "spokes configured and capture installed", func(ctx context.Context) (bool, string, error) {
		var hubCfg int64
		if err := hubPool.QueryRow(ctx,
			`SELECT coalesce((SELECT value::bigint FROM hs_meta WHERE key = 'config_version'), 0)`).Scan(&hubCfg); err != nil {
			return false, "", err
		}
		if hubCfg == 0 {
			return false, "hub config_version=0", nil
		}
		for _, s := range spokes {
			resp, _, ok := s.lastHello()
			if !ok {
				return false, s.nodeID + " has not completed hello", nil
			}
			if resp.NodeStatus != "active" {
				return false, fmt.Sprintf("%s hello status=%s", s.nodeID, resp.NodeStatus), nil
			}
			var localCfg int64
			if err := s.pool.QueryRow(ctx,
				`SELECT coalesce((SELECT value::bigint FROM hs_meta WHERE key = 'config_version'), 0)`).Scan(&localCfg); err != nil {
				return false, "", err
			}
			if localCfg != hubCfg {
				return false, fmt.Sprintf("%s config_version=%d want %d", s.nodeID, localCfg, hubCfg), nil
			}
			var tables int
			if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM hs_table`).Scan(&tables); err != nil {
				return false, "", err
			}
			if tables != len(haCaptureTables) {
				return false, fmt.Sprintf("%s hs_table rows=%d", s.nodeID, tables), nil
			}
			var triggers int
			if err := s.pool.QueryRow(ctx, haTriggerCountSQL).Scan(&triggers); err != nil {
				return false, "", err
			}
			if triggers < len(haCaptureTables)*2 {
				return false, fmt.Sprintf("%s capture triggers=%d", s.nodeID, triggers), nil
			}
		}
		return true, "", nil
	})
}

// waitAgentsRecovered waits until every unchanged agent has completed a
// successful hello against the restarted hub (since) and sees active status.
func waitAgentsRecovered(t testing.TB, spokes []*haSpoke, since time.Time, timeout time.Duration) {
	t.Helper()
	haWaitFor(t, timeout, "unchanged agents recovered after hub restart", func(_ context.Context) (bool, string, error) {
		for _, s := range spokes {
			resp, at, ok := s.lastHello()
			if !ok || !at.After(since) {
				return false, fmt.Sprintf("%s last hello at=%v ok=%v since=%v", s.nodeID, at, ok, since), nil
			}
			if resp.NodeStatus != "active" {
				return false, fmt.Sprintf("%s status=%s", s.nodeID, resp.NodeStatus), nil
			}
		}
		return true, "", nil
	})
}

// saleWriter commits single-row sale transactions on a spoke continuously
// until stopped, independent of hub availability (the spoke database is not
// part of the hub failover).
type saleWriter struct {
	nodeID string
	pool   *pgxpool.Pool
	delay  time.Duration

	stopCh   chan struct{}
	done     chan struct{}
	stopOnce sync.Once

	mu  sync.Mutex
	ids map[int64]struct{}
	err error
	seq int64
}

func startSaleWriter(t testing.TB, s *haSpoke, delay time.Duration) *saleWriter {
	t.Helper()
	w := &saleWriter{
		nodeID: s.nodeID,
		pool:   s.pool,
		delay:  delay,
		stopCh: make(chan struct{}),
		done:   make(chan struct{}),
		ids:    make(map[int64]struct{}),
	}
	go w.run()
	t.Cleanup(w.stopQuietly)
	return w
}

func (w *saleWriter) run() {
	defer close(w.done)
	for {
		select {
		case <-w.stopCh:
			return
		default:
		}
		w.seq++
		id := w.seq
		_, err := w.pool.Exec(context.Background(),
			`INSERT INTO public.sale (site_id, sale_id, total, qty) VALUES ($1, $2, $3, $4)`,
			w.nodeID, id, id*100, int(id%9)+1)
		if err != nil {
			w.mu.Lock()
			if w.err == nil {
				w.err = err
			}
			w.mu.Unlock()
			return
		}
		w.mu.Lock()
		w.ids[id] = struct{}{}
		w.mu.Unlock()
		timer := time.NewTimer(w.delay)
		select {
		case <-w.stopCh:
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (w *saleWriter) stopOnceClose() {
	w.stopOnce.Do(func() { close(w.stopCh) })
}

func (w *saleWriter) stopQuietly() {
	w.stopOnceClose()
	<-w.done
}

func (w *saleWriter) stopAndCollect(t testing.TB) map[int64]struct{} {
	t.Helper()
	w.stopOnceClose()
	<-w.done
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		t.Fatalf("sale writer %s: %v", w.nodeID, w.err)
	}
	out := make(map[int64]struct{}, len(w.ids))
	for id := range w.ids {
		out[id] = struct{}{}
	}
	return out
}

type catalogWrites struct {
	productIDs []int
	priceIDs   map[string][]int
}

func writeCatalog(ctx context.Context, pool *pgxpool.Pool, startID, count int) (catalogWrites, error) {
	cw := catalogWrites{priceIDs: make(map[string][]int)}
	for i := 0; i < count; i++ {
		id := startID + i
		if _, err := pool.Exec(ctx,
			`INSERT INTO public.product (product_id, sku, name) VALUES ($1, $2, $3)`,
			id, fmt.Sprintf("sku-%d", id), fmt.Sprintf("product-%d", id)); err != nil {
			return cw, fmt.Errorf("insert product %d: %w", id, err)
		}
		cw.productIDs = append(cw.productIDs, id)
		for _, store := range []string{haStore1, haStore2} {
			if _, err := pool.Exec(ctx,
				`INSERT INTO public.price (store_id, product_id, amount) VALUES ($1, $2, $3)`,
				store, id, int64(id)*1000); err != nil {
				return cw, fmt.Errorf("insert price %s/%d: %w", store, id, err)
			}
			cw.priceIDs[store] = append(cw.priceIDs[store], id)
		}
	}
	return cw, nil
}

func writeSales(ctx context.Context, pool *pgxpool.Pool, nodeID string, startID, count int) (map[int64]struct{}, error) {
	out := make(map[int64]struct{}, count)
	for i := 0; i < count; i++ {
		id := startID + i
		if _, err := pool.Exec(ctx,
			`INSERT INTO public.sale (site_id, sale_id, total, qty) VALUES ($1, $2, $3, $4)`,
			nodeID, id, int64(id)*100, int(id%9)+1); err != nil {
			return out, fmt.Errorf("insert sale %s/%d: %w", nodeID, id, err)
		}
		out[int64(id)] = struct{}{}
	}
	return out, nil
}

func haTableDigest(ctx context.Context, pool *pgxpool.Pool, table, where, orderBy string) (int64, string, error) {
	query := fmt.Sprintf(
		`SELECT count(*), coalesce(md5(string_agg(to_jsonb(x)::text, '|' ORDER BY %s)), '') FROM %s x %s`,
		orderBy, table, where)
	var n int64
	var sum string
	if err := pool.QueryRow(ctx, query).Scan(&n, &sum); err != nil {
		return 0, "", fmt.Errorf("digest %s: %w", table, err)
	}
	return n, sum, nil
}

func haQueryInt(ctx context.Context, pool *pgxpool.Pool, query string, args ...any) (int64, error) {
	var n int64
	if err := pool.QueryRow(ctx, query, args...).Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}

// waitConverged waits until hub and both spokes hold the expected sale rows
// and hub-owned catalog rows, every table digest matches, and no hs_batch is
// open on any node.
func waitConverged(
	t testing.TB,
	timeout time.Duration,
	hubPool *pgxpool.Pool,
	spokes []*haSpoke,
	expectedSales map[string]int64,
	cw catalogWrites,
) {
	t.Helper()
	haWaitFor(t, timeout, "hub and spokes converged with no open batches", func(ctx context.Context) (bool, string, error) {
		hubOpen, err := haQueryInt(ctx, hubPool, `SELECT count(*) FROM hs_batch WHERE status <> 'acked'`)
		if err != nil {
			return false, "", err
		}
		if hubOpen != 0 {
			return false, fmt.Sprintf("hub open hs_batch rows=%d", hubOpen), nil
		}
		hubProdN, hubProdSum, err := haTableDigest(ctx, hubPool, "public.product", "", "product_id")
		if err != nil {
			return false, "", err
		}
		if hubProdN != int64(len(cw.productIDs)) {
			return false, fmt.Sprintf("hub product rows=%d want %d", hubProdN, len(cw.productIDs)), nil
		}
		hubCatalogMax, err := haQueryInt(ctx, hubPool,
			`SELECT coalesce(max(commit_no), 0) FROM hs_txn WHERE channel = 'catalog' AND commit_no IS NOT NULL`)
		if err != nil {
			return false, "", err
		}
		for _, s := range spokes {
			spokeOpen, err := haQueryInt(ctx, s.pool, `SELECT count(*) FROM hs_batch WHERE status <> 'acked'`)
			if err != nil {
				return false, "", err
			}
			if spokeOpen != 0 {
				return false, fmt.Sprintf("%s open hs_batch rows=%d", s.nodeID, spokeOpen), nil
			}
			wantSales := expectedSales[s.nodeID]

			spokeSaleN, spokeSaleSum, err := haTableDigest(ctx, s.pool, "public.sale", "", "site_id, sale_id")
			if err != nil {
				return false, "", err
			}
			hubSaleN, hubSaleSum, err := haTableDigest(ctx, hubPool, "public.sale",
				fmt.Sprintf("WHERE site_id = '%s'", s.nodeID), "site_id, sale_id")
			if err != nil {
				return false, "", err
			}
			if spokeSaleN != wantSales || hubSaleN != wantSales {
				return false, fmt.Sprintf("%s sales spoke=%d hub=%d want=%d", s.nodeID, spokeSaleN, hubSaleN, wantSales), nil
			}
			var catalogAcked int64
			if err := hubPool.QueryRow(ctx,
				`SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = 'catalog'), 0)`,
				s.nodeID).Scan(&catalogAcked); err != nil {
				return false, "", err
			}
			if catalogAcked != hubCatalogMax {
				return false, fmt.Sprintf("%s hub catalog cursor=%d want %d", s.nodeID, catalogAcked, hubCatalogMax), nil
			}
			spokeSaleMax, err := haQueryInt(ctx, s.pool,
				`SELECT coalesce(max(commit_no), 0) FROM hs_txn WHERE channel = 'trading' AND commit_no IS NOT NULL`)
			if err != nil {
				return false, "", err
			}
			var saleAcked int64
			if err := s.pool.QueryRow(ctx,
				`SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = 'hub' AND channel = 'trading'), 0)`).Scan(&saleAcked); err != nil {
				return false, "", err
			}
			if saleAcked != spokeSaleMax {
				return false, fmt.Sprintf("%s local trading cursor=%d want %d", s.nodeID, saleAcked, spokeSaleMax), nil
			}
			if spokeSaleSum != hubSaleSum {
				return false, fmt.Sprintf("%s sale checksum spoke=%s hub=%s", s.nodeID, spokeSaleSum, hubSaleSum), nil
			}

			spokeProdN, spokeProdSum, err := haTableDigest(ctx, s.pool, "public.product", "", "product_id")
			if err != nil {
				return false, "", err
			}
			if spokeProdN != hubProdN || spokeProdSum != hubProdSum {
				return false, fmt.Sprintf("%s product spoke=%d/%s hub=%d/%s", s.nodeID, spokeProdN, spokeProdSum, hubProdN, hubProdSum), nil
			}

			wantPrices := len(cw.priceIDs[s.nodeID])
			spokePriceN, spokePriceSum, err := haTableDigest(ctx, s.pool, "public.price", "", "store_id, product_id")
			if err != nil {
				return false, "", err
			}
			hubPriceN, hubPriceSum, err := haTableDigest(ctx, hubPool, "public.price",
				fmt.Sprintf("WHERE store_id = '%s'", s.nodeID), "store_id, product_id")
			if err != nil {
				return false, "", err
			}
			if spokePriceN != int64(wantPrices) || hubPriceN != int64(wantPrices) {
				return false, fmt.Sprintf("%s prices spoke=%d hub=%d want=%d", s.nodeID, spokePriceN, hubPriceN, wantPrices), nil
			}
			if spokePriceSum != hubPriceSum {
				return false, fmt.Sprintf("%s price checksum spoke=%s hub=%s", s.nodeID, spokePriceSum, hubPriceSum), nil
			}
		}
		return true, "", nil
	})
}

// assertChecksumsEqual uses internal/verify (the same comparison as
// `hubsync admin verify`) for every table from hub to each spoke.
func assertChecksumsEqual(t testing.TB, hubPool *pgxpool.Pool, spokes []*haSpoke) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	for _, s := range spokes {
		checks := []struct {
			table string
			where string
		}{
			{table: "public.product", where: ""},
			{table: "public.price", where: fmt.Sprintf("t.store_id = '%s'", s.nodeID)},
			{table: "public.sale", where: fmt.Sprintf("t.site_id = '%s'", s.nodeID)},
		}
		for _, c := range checks {
			rep, err := verify.Compare(ctx, hubPool, s.pool, verify.Options{
				Tables: []string{c.table},
				Ranges: 8,
				Where:  c.where,
			})
			if err != nil {
				t.Fatalf("verify %s hub vs %s: %v", c.table, s.nodeID, err)
			}
			if !rep.Equal() {
				var b stringsBuilder
				_ = rep.WriteText(&b)
				t.Fatalf("verify %s hub vs %s not equal:\n%s", c.table, s.nodeID, b.String())
			}
		}
	}
}

// stringsBuilder avoids importing strings only for one builder in this file.
type stringsBuilder struct {
	b []byte
}

func (s *stringsBuilder) Write(p []byte) (int, error) {
	s.b = append(s.b, p...)
	return len(p), nil
}

func (s *stringsBuilder) String() string { return string(s.b) }

// assertNoOpenBatches checks that no batch is non-acked on any node and that
// none has been non-acked for longer than the quiescence wait window.
func assertNoOpenBatches(t testing.TB, pools map[string]*pgxpool.Pool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for name, pool := range pools {
		n, err := haQueryInt(ctx, pool, `SELECT count(*) FROM hs_batch WHERE status <> 'acked'`)
		if err != nil {
			t.Fatalf("%s hs_batch query: %v", name, err)
		}
		if n != 0 {
			t.Fatalf("%s has %d non-acked hs_batch rows after quiescence", name, n)
		}
		old, err := haQueryInt(ctx, pool,
			`SELECT count(*) FROM hs_batch WHERE status <> 'acked' AND created_at < now() - interval '30 seconds'`)
		if err != nil {
			t.Fatalf("%s old hs_batch query: %v", name, err)
		}
		if old != 0 {
			t.Fatalf("%s has %d non-acked hs_batch rows older than 30s", name, old)
		}
	}
}

// assertNoDuplicateApplied checks hs_applied_batch for duplicate (peer,
// batch_id) pairs on every node.
func assertNoDuplicateApplied(t testing.TB, pools map[string]*pgxpool.Pool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for name, pool := range pools {
		n, err := haQueryInt(ctx, pool, `
			SELECT count(*) FROM (
				SELECT peer, batch_id FROM hs_applied_batch
				GROUP BY peer, batch_id HAVING count(*) > 1
			) d`)
		if err != nil {
			t.Fatalf("%s hs_applied_batch duplicate query: %v", name, err)
		}
		if n != 0 {
			t.Fatalf("%s hs_applied_batch has %d duplicate (peer, batch_id) pairs", name, n)
		}
	}
}

func assertRowCount(t testing.TB, pool *pgxpool.Pool, what, query string, want int64, args ...any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	got, err := haQueryInt(ctx, pool, query, args...)
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	if got != want {
		t.Fatalf("%s = %d, want %d", what, got, want)
	}
}
