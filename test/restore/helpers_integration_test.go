//go:build integration

package restore

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/agent"
	"hubsync/internal/db"
	"hubsync/internal/hub"
	"hubsync/internal/syncconf"
	"hubsync/internal/testutil"
)

const (
	restoreChannelCatalog = "catalog"
	restoreChannelTrading = "trading"

	restoreRowsPerSpokePerPhase = 250
	restoreTotalSpokes          = 2

	restoreProductDDL = `CREATE TABLE public.product (
		product_id int PRIMARY KEY,
		sku        text NOT NULL,
		name       text NOT NULL,
		price      numeric(14,2) NOT NULL
	)`
	restoreSaleDDL = `CREATE TABLE public.sale (
		store_id   int NOT NULL,
		sale_id    int NOT NULL,
		product_id int NOT NULL,
		qty        int NOT NULL,
		total      numeric(14,2) NOT NULL,
		PRIMARY KEY (store_id, sale_id)
	)`

	restoreSyncYAML = `version: 1
channels:
  catalog:
    priority: 10
    max_rows: 10
  trading:
    priority: 20
    max_rows: 100
tables:
  public.product:
    channel: catalog
    capture: row
  public.sale:
    channel: trading
    capture: row
routes:
  - tables: [public.product]
    flows: [hub->store]
  - tables: [public.sale]
    flows: [store->hub]
`
)

var (
	restoreQuiesceTimeout = 120 * time.Second
	restoreLoadTimeout    = 180 * time.Second
	restoreStopTimeout    = 30 * time.Second
)

func restoreLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func restoreExec(t testing.TB, ctx context.Context, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(ctx, query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func restoreQueryInt(t testing.TB, ctx context.Context, pool *pgxpool.Pool, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(ctx, query, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return n
}

func restoreQueryString(t testing.TB, ctx context.Context, pool *pgxpool.Pool, query string, args ...any) string {
	t.Helper()
	var s string
	if err := pool.QueryRow(ctx, query, args...).Scan(&s); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return s
}

func restoreDSNParts(t testing.TB, dsn string) (dbName, adminDSN string) {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil || u.Scheme == "" {
		t.Fatalf("parse database dsn %q: %v", dsn, err)
	}
	dbName = strings.TrimPrefix(u.Path, "/")
	if dbName == "" {
		t.Fatalf("database dsn %q has no database name", dsn)
	}
	adminURL := *u
	adminURL.Path = "/postgres"
	return dbName, adminURL.String()
}

func restoreOpenPool(t testing.TB, ctx context.Context, dsn string) *pgxpool.Pool {
	t.Helper()
	pool, err := db.NewPool(ctx, dsn, db.PoolOptions{})
	if err != nil {
		t.Fatalf("open pool: %v", err)
	}
	return pool
}

func restoreInitNode(t testing.TB, ctx context.Context, pool *pgxpool.Pool, nodeID, group string) {
	t.Helper()
	if err := admin.Init(ctx, pool, admin.InitOptions{NodeID: nodeID, NodeGroup: group}); err != nil {
		t.Fatalf("admin.Init %s/%s: %v", nodeID, group, err)
	}
}

func restoreAdminConn(t testing.TB, ctx context.Context, adminDSN string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatalf("connect admin database: %v", err)
	}
	return conn
}

func restoreDropDatabase(t testing.TB, ctx context.Context, adminDSN, name string) {
	t.Helper()
	conn := restoreAdminConn(t, ctx, adminDSN)
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(ctx, "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)"); err != nil {
		t.Fatalf("drop database %s: %v", name, err)
	}
}

func restoreDropDatabaseQuiet(adminDSN, name string) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		return
	}
	defer func() { _ = conn.Close(ctx) }()
	_, _ = conn.Exec(ctx, "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)")
}

// restoreCloneDatabase copies templateDB to a fresh targetDB on the same
// server. The template database must have no other sessions: the caller stops
// every process using it and closes its pool first; stray backends are
// terminated before CREATE DATABASE ... TEMPLATE.
func restoreCloneDatabase(t testing.TB, ctx context.Context, adminDSN, templateDB, targetDB string) {
	t.Helper()
	conn := restoreAdminConn(t, ctx, adminDSN)
	defer func() { _ = conn.Close(ctx) }()
	_, _ = conn.Exec(ctx, `
		SELECT pg_terminate_backend(pid)
		  FROM pg_stat_activity
		 WHERE datname = $1 AND pid <> pg_backend_pid()`, templateDB)

	createSQL := "CREATE DATABASE " + pgx.Identifier{targetDB}.Sanitize() +
		" TEMPLATE " + pgx.Identifier{templateDB}.Sanitize()
	deadline := time.Now().Add(15 * time.Second)
	for {
		_, err := conn.Exec(ctx, createSQL)
		if err == nil {
			return
		}
		if !strings.Contains(err.Error(), "being accessed by other users") || time.Now().After(deadline) {
			t.Fatalf("clone database %s -> %s: %v", templateDB, targetDB, err)
		}
		time.Sleep(150 * time.Millisecond)
	}
}

// restoreReplaceDatabase drops liveDB and recreates it from snapshotDB.
func restoreReplaceDatabase(t testing.TB, ctx context.Context, adminDSN, liveDB, snapshotDB string) {
	t.Helper()
	resetCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	conn := restoreAdminConn(t, resetCtx, adminDSN)
	defer func() { _ = conn.Close(resetCtx) }()
	if _, err := conn.Exec(resetCtx,
		"DROP DATABASE IF EXISTS "+pgx.Identifier{liveDB}.Sanitize()+" WITH (FORCE)"); err != nil {
		t.Fatalf("drop database %s: %v", liveDB, err)
	}
	resetCtx2, cancel2 := context.WithTimeout(ctx, 30*time.Second)
	defer cancel2()
	if _, err := conn.Exec(resetCtx2,
		"CREATE DATABASE "+pgx.Identifier{liveDB}.Sanitize()+
			" TEMPLATE "+pgx.Identifier{snapshotDB}.Sanitize()); err != nil {
		t.Fatalf("restore database %s from %s: %v", liveDB, snapshotDB, err)
	}
}

// restoreHub is an in-process hub whose lifecycle can be stopped and started
// on the same listener addresses so agents keep working across a restore.
type restoreHub struct {
	t        *testing.T
	dsn      string
	dbName   string
	adminDSN string
	pool     *pgxpool.Pool
	pubAddr  string
	admAddr  string
	url      string
	srv      *hub.Server
	pubLn    net.Listener
	admLn    net.Listener
	cancel   context.CancelFunc
	done     chan error
	started  bool
	mu       sync.Mutex
	closed   bool
}

func newRestoreHub(t *testing.T) *restoreHub {
	t.Helper()
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	h := &restoreHub{t: t, pool: pool}
	h.dsn = testutil.DSN(t, pool)
	h.dbName, h.adminDSN = restoreDSNParts(t, h.dsn)
	restoreInitNode(t, ctx, pool, "hub", "hub")
	restoreExec(t, ctx, pool, restoreProductDDL)
	restoreExec(t, ctx, pool, restoreSaleDDL)

	f, err := syncconf.Parse([]byte(restoreSyncYAML))
	if err != nil {
		t.Fatalf("parse sync config: %v", err)
	}
	if _, err := admin.Apply(ctx, pool, f, admin.ApplyOptions{Confirm: true}); err != nil {
		t.Fatalf("admin.Apply: %v", err)
	}
	if err := admin.NewCaptureInstaller(pool).Install(ctx, "public.product"); err != nil {
		t.Fatalf("capture install public.product: %v", err)
	}
	t.Cleanup(func() {
		h.stop(t, false)
		h.closePool()
	})
	return h
}

func listenRestore(t testing.TB, addr string) net.Listener {
	t.Helper()
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	var lastErr error
	for i := 0; i < 80; i++ {
		ln, err := net.Listen("tcp", addr)
		if err == nil {
			return ln
		}
		lastErr = err
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("listen %s: %v", addr, lastErr)
	return nil
}

func (h *restoreHub) start(t testing.TB) {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.started {
		t.Fatal("restoreHub: already started")
	}
	if h.pool == nil {
		t.Fatal("restoreHub: nil pool")
	}
	pub := listenRestore(t, h.pubAddr)
	adm := listenRestore(t, h.admAddr)
	h.pubAddr = pub.Addr().String()
	h.admAddr = adm.Addr().String()
	srv, err := hub.New(hub.Options{
		NodeID:   "hub",
		Pool:     h.pool,
		Logger:   restoreLogger(),
		Version:  "restore-rehearsal",
		Registry: prometheus.NewRegistry(),
	})
	if err != nil {
		_ = pub.Close()
		_ = adm.Close()
		t.Fatalf("hub.New: %v", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	h.srv = srv
	h.pubLn = pub
	h.admLn = adm
	h.cancel = cancel
	h.done = done
	h.started = true
	h.url = "http://" + pub.Addr().String()
	go func() { done <- srv.Run(runCtx, pub, adm, nil) }()
	waitHTTPOK(t, h.url+"/healthz", 15*time.Second)
	waitHTTPOK(t, "http://"+h.admAddr+"/readyz", 15*time.Second)
}

func waitHTTPOK(t testing.TB, rawURL string, timeout time.Duration) {
	t.Helper()
	client := &http.Client{Timeout: 1500 * time.Millisecond}
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		resp, err := client.Get(rawURL)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
			lastErr = fmt.Errorf("status %d", resp.StatusCode)
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			t.Fatalf("GET %s did not become ready within %s: %v", rawURL, timeout, lastErr)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (h *restoreHub) stop(t testing.TB, fatal bool) {
	t.Helper()
	h.mu.Lock()
	if !h.started {
		h.mu.Unlock()
		return
	}
	cancel, done := h.cancel, h.done
	pub, adm := h.pubLn, h.admLn
	h.started = false
	h.srv = nil
	h.cancel = nil
	h.done = nil
	h.pubLn = nil
	h.admLn = nil
	h.mu.Unlock()

	cancel()
	var runErr error
	timedOut := false
	select {
	case runErr = <-done:
	case <-time.After(restoreStopTimeout):
		timedOut = true
	}
	if pub != nil {
		_ = pub.Close()
	}
	if adm != nil {
		_ = adm.Close()
	}
	if fatal {
		if timedOut {
			t.Errorf("restoreHub: did not stop within %s", restoreStopTimeout)
		}
		if runErr != nil {
			t.Errorf("restoreHub: Run returned error: %v", runErr)
		}
	}
}

func (h *restoreHub) closePool() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.pool != nil {
		h.pool.Close()
		h.pool = nil
	}
}

func (h *restoreHub) reopenPool(t testing.TB, ctx context.Context, reinit bool) {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	pool := restoreOpenPool(t, ctx, h.dsn)
	if reinit {
		restoreInitNode(t, ctx, pool, "hub", "hub")
	}
	h.pool = pool
}

func (h *restoreHub) snapshot(t testing.TB, ctx context.Context, snapshotDB string) {
	t.Helper()
	h.stop(t, true)
	h.closePool()
	restoreCloneDatabase(t, ctx, h.adminDSN, h.dbName, snapshotDB)
	h.reopenPool(t, ctx, false)
	h.start(t)
}

func (h *restoreHub) restoreFromSnapshot(t testing.TB, ctx context.Context, snapshotDB string) {
	t.Helper()
	h.stop(t, true)
	h.closePool()
	restoreReplaceDatabase(t, ctx, h.adminDSN, h.dbName, snapshotDB)
	h.reopenPool(t, ctx, true)
	h.start(t)
}

func (h *restoreHub) registerNode(t testing.TB, ctx context.Context, nodeID string) string {
	t.Helper()
	token, err := admin.RegisterNode(ctx, h.pool, nodeID, "store", rand.Reader)
	if err != nil {
		t.Fatalf("register node %s: %v", nodeID, err)
	}
	return token
}

// restoreSpoke is a spoke database plus its controlled agent process.
type restoreSpoke struct {
	t        *testing.T
	nodeID   string
	token    string
	dsn      string
	dbName   string
	adminDSN string
	pool     *pgxpool.Pool

	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan error
	client *http.Client
}

func newRestoreSpoke(t *testing.T, ctx context.Context, h *restoreHub, nodeID string) *restoreSpoke {
	t.Helper()
	pool := testutil.NewMigratedDB(t, nodeID)
	s := &restoreSpoke{t: t, nodeID: nodeID, pool: pool}
	s.dsn = testutil.DSN(t, pool)
	s.dbName, s.adminDSN = restoreDSNParts(t, s.dsn)
	restoreInitNode(t, ctx, pool, nodeID, "store")
	restoreExec(t, ctx, pool, restoreProductDDL)
	restoreExec(t, ctx, pool, restoreSaleDDL)
	s.token = h.registerNode(t, ctx, nodeID)
	t.Cleanup(func() {
		s.stopAgent(t, false)
		s.mu.Lock()
		if s.pool != nil {
			s.pool.Close()
			s.pool = nil
		}
		s.mu.Unlock()
	})
	return s
}

func (s *restoreSpoke) startAgent(t testing.TB, hubURL string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancel != nil {
		t.Fatalf("agent %s already started", s.nodeID)
	}
	if s.pool == nil {
		t.Fatalf("agent %s has nil pool", s.nodeID)
	}
	client, err := agent.NewHTTPClient("")
	if err != nil {
		t.Fatalf("agent %s HTTP client: %v", s.nodeID, err)
	}
	ag, err := agent.New(agent.Options{
		NodeID:       s.nodeID,
		HubURL:       hubURL,
		Token:        s.token,
		HTTPClient:   client,
		Pool:         s.pool,
		Logger:       restoreLogger(),
		Version:      "restore-rehearsal",
		PollInterval: 50 * time.Millisecond,
		Registry:     prometheus.NewRegistry(),
	})
	if err != nil {
		client.CloseIdleConnections()
		t.Fatalf("agent.New %s: %v", s.nodeID, err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	s.cancel = cancel
	s.done = done
	s.client = client
	go func() { done <- ag.Run(runCtx) }()
}

func (s *restoreSpoke) stopAgent(t testing.TB, fatal bool) {
	t.Helper()
	s.mu.Lock()
	if s.cancel == nil {
		s.mu.Unlock()
		return
	}
	cancel, done, client := s.cancel, s.done, s.client
	s.cancel = nil
	s.done = nil
	s.client = nil
	s.mu.Unlock()

	cancel()
	var runErr error
	timedOut := false
	select {
	case runErr = <-done:
	case <-time.After(restoreStopTimeout):
		timedOut = true
	}
	if client != nil {
		client.CloseIdleConnections()
	}
	if fatal {
		if timedOut {
			t.Errorf("agent %s did not stop within %s", s.nodeID, restoreStopTimeout)
		}
		if runErr != nil {
			t.Errorf("agent %s Run returned error: %v", s.nodeID, runErr)
		}
	}
}

func (s *restoreSpoke) closePool() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pool != nil {
		s.pool.Close()
		s.pool = nil
	}
}

func (s *restoreSpoke) reopenPool(t testing.TB, ctx context.Context, reinit bool) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	pool := restoreOpenPool(t, ctx, s.dsn)
	if reinit {
		restoreInitNode(t, ctx, pool, s.nodeID, "store")
	}
	s.pool = pool
}

func (s *restoreSpoke) snapshot(t testing.TB, ctx context.Context, snapshotDB string) {
	t.Helper()
	s.stopAgent(t, true)
	s.closePool()
	restoreCloneDatabase(t, ctx, s.adminDSN, s.dbName, snapshotDB)
	s.reopenPool(t, ctx, false)
}

func (s *restoreSpoke) restoreFromSnapshot(t testing.TB, ctx context.Context, snapshotDB string) {
	t.Helper()
	s.stopAgent(t, true)
	s.closePool()
	restoreReplaceDatabase(t, ctx, s.adminDSN, s.dbName, snapshotDB)
	s.reopenPool(t, ctx, true)
}

// writeSales emits rows sales in transactions of 25 rows, from baseID upward.
func writeSales(t testing.TB, ctx context.Context, pool *pgxpool.Pool, storeID, baseID, rows int) {
	t.Helper()
	const chunkRows = 25
	if rows%chunkRows != 0 {
		t.Fatalf("sales rows %d not a multiple of %d", rows, chunkRows)
	}
	for c := 0; c < rows/chunkRows; c++ {
		start := baseID + c*chunkRows
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin sales tx: %v", err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO public.sale (store_id, sale_id, product_id, qty, total)
			SELECT $1, $2 + g, 1 + (g % 10), 1 + (g % 5),
			       (($2 + g) % 100)::numeric + 0.50
			  FROM generate_series(0, $3::int - 1) g`, storeID, start, chunkRows); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("insert sales chunk: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit sales chunk: %v", err)
		}
	}
}

// writeCatalogPhaseA writes 20 new products in 10 transactions.
func writeCatalogPhaseA(t testing.TB, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	for txNo := 1; txNo <= 10; txNo++ {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin catalog A tx %d: %v", txNo, err)
		}
		for j := 0; j < 2; j++ {
			id := (txNo-1)*2 + j + 1
			sku := fmt.Sprintf("A-%02d", id)
			name := fmt.Sprintf("phaseA-%02d", id)
			price := fmt.Sprintf("%d.25", id)
			if _, err := tx.Exec(ctx,
				`INSERT INTO public.product (product_id, sku, name, price)
				 VALUES ($1, $2, $3, $4::numeric)`, id, sku, name, price); err != nil {
				_ = tx.Rollback(ctx)
				t.Fatalf("insert product %d: %v", id, err)
			}
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit catalog A tx %d: %v", txNo, err)
		}
	}
}

// writeCatalogPhaseB updates products 1..10 and inserts products 21..40 in 10
// transactions. The function is re-run by the operator after a hub restore to
// re-apply hub-origin changes lost with the post-snapshot data.
func writeCatalogPhaseB(t testing.TB, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	for txNo := 1; txNo <= 10; txNo++ {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin catalog B tx %d: %v", txNo, err)
		}
		updID := txNo
		if _, err := tx.Exec(ctx,
			`UPDATE public.product SET name = $2, price = $3::numeric WHERE product_id = $1`,
			updID, fmt.Sprintf("phaseB-%02d", updID), fmt.Sprintf("%d.75", updID)); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("update product %d: %v", updID, err)
		}
		for j := 0; j < 2; j++ {
			id := 20 + (txNo-1)*2 + j + 1
			sku := fmt.Sprintf("A-%02d", id)
			name := fmt.Sprintf("phaseB-%02d", id)
			price := fmt.Sprintf("%d.75", id)
			if _, err := tx.Exec(ctx,
				`INSERT INTO public.product (product_id, sku, name, price)
				 VALUES ($1, $2, $3, $4::numeric)`, id, sku, name, price); err != nil {
				_ = tx.Rollback(ctx)
				t.Fatalf("insert product %d: %v", id, err)
			}
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit catalog B tx %d: %v", txNo, err)
		}
	}
}

func restoreDigest(t testing.TB, ctx context.Context, pool *pgxpool.Pool, table, where, orderBy string) (int64, string) {
	t.Helper()
	query := fmt.Sprintf(
		"SELECT count(*), coalesce(md5(string_agg(to_jsonb(x)::text, '|' ORDER BY %s)), '') FROM %s x %s",
		orderBy, table, where)
	var n int64
	var sum string
	if err := pool.QueryRow(ctx, query).Scan(&n, &sum); err != nil {
		t.Fatalf("digest %s %s: %v", table, where, err)
	}
	return n, sum
}

func digestNoFail(ctx context.Context, pool *pgxpool.Pool, table, where, orderBy string) (int64, string, error) {
	query := fmt.Sprintf(
		"SELECT count(*), coalesce(md5(string_agg(to_jsonb(x)::text, '|' ORDER BY %s)), '') FROM %s x %s",
		orderBy, table, where)
	var n int64
	var sum string
	if err := pool.QueryRow(ctx, query).Scan(&n, &sum); err != nil {
		return 0, "", fmt.Errorf("digest %s %s: %w", table, where, err)
	}
	return n, sum, nil
}

func waitFor(t testing.TB, timeout time.Duration, what string, cond func() (bool, error)) {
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
		time.Sleep(50 * time.Millisecond)
	}
}

func restoreWaitNodeActive(t testing.TB, ctx context.Context, pool *pgxpool.Pool, nodeID string, timeout time.Duration) {
	t.Helper()
	waitFor(t, timeout, fmt.Sprintf("node %s active", nodeID), func() (bool, error) {
		var status string
		err := pool.QueryRow(ctx, `SELECT status FROM hs_node WHERE node_id = $1`, nodeID).Scan(&status)
		if err != nil {
			return false, err
		}
		return status == "active", nil
	})
}

func restoreWaitConfigSynced(t testing.TB, ctx context.Context, pool *pgxpool.Pool, timeout time.Duration) {
	t.Helper()
	waitFor(t, timeout, "config synced", func() (bool, error) {
		var version int64
		err := pool.QueryRow(ctx, `
			SELECT coalesce((SELECT value::bigint FROM hs_meta WHERE key = 'config_version'), 0)`).Scan(&version)
		if err != nil {
			return false, err
		}
		if version <= 0 {
			return false, nil
		}
		var tables int64
		err = pool.QueryRow(ctx, `SELECT count(*) FROM hs_table`).Scan(&tables)
		if err != nil {
			return false, err
		}
		return tables >= 2, nil
	})
}

func waitClusterQuiesced(
	t testing.TB,
	ctx context.Context,
	h *restoreHub,
	spokes []*restoreSpoke,
	spokesWithSales int,
	salesPerSpoke int,
	wantProducts int,
	timeout time.Duration,
	label string,
) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last string
	for {
		last = clusterQuiesceProblem(ctx, h, spokes[:spokesWithSales], salesPerSpoke, wantProducts)
		if last == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: not quiescent after %s: %s", label, timeout, last)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func clusterQuiesceProblem(
	ctx context.Context,
	h *restoreHub,
	spokes []*restoreSpoke,
	salesPerSpoke int,
	wantProducts int,
) string {
	hpCount, hpSum, err := digestNoFail(ctx, h.pool, "public.product", "", "product_id")
	if err != nil {
		return err.Error()
	}
	if hpCount != int64(wantProducts) {
		return fmt.Sprintf("hub product count=%d want %d", hpCount, wantProducts)
	}
	for _, s := range spokes {
		spCount, spSum, err := digestNoFail(ctx, s.pool, "public.product", "", "product_id")
		if err != nil {
			return err.Error()
		}
		if spCount != hpCount || spSum != hpSum {
			return fmt.Sprintf("%s product digest (%d,%s) != hub (%d,%s)", s.nodeID, spCount, spSum, hpCount, hpSum)
		}
		storeID := 1
		if s.nodeID == "store2" {
			storeID = 2
		}
		where := fmt.Sprintf("WHERE store_id = %d", storeID)
		hsCount, hsSum, err := digestNoFail(ctx, h.pool, "public.sale", where, "store_id, sale_id")
		if err != nil {
			return err.Error()
		}
		ssCount, ssSum, err := digestNoFail(ctx, s.pool, "public.sale", "", "store_id, sale_id")
		if err != nil {
			return err.Error()
		}
		if ssCount != int64(salesPerSpoke) || hsCount != ssCount || hsSum != ssSum {
			return fmt.Sprintf("%s sale hub=(%d,%s) spoke=(%d,%s) want rows=%d",
				s.nodeID, hsCount, hsSum, ssCount, ssSum, salesPerSpoke)
		}
		// Spoke push cursor on the spoke is caught up with its own trading txns.
		var localMax, localCursor, localOpen int64
		if err := s.pool.QueryRow(ctx, `
			SELECT coalesce((SELECT max(commit_no) FROM hs_txn
			                  WHERE channel = 'trading' AND commit_no IS NOT NULL), 0),
			       coalesce((SELECT acked_no FROM hs_cursor
			                  WHERE peer = 'hub' AND channel = 'trading'), 0),
			       (SELECT count(*) FROM hs_batch
			         WHERE peer = 'hub' AND channel = 'trading'
			           AND status IN ('ready','sent','failed'))`).Scan(&localMax, &localCursor, &localOpen); err != nil {
			return fmt.Sprintf("%s read local cursors: %v", s.nodeID, err)
		}
		if localMax == 0 || localCursor != localMax || localOpen != 0 {
			return fmt.Sprintf("%s local push cursor=%d max=%d open=%d", s.nodeID, localCursor, localMax, localOpen)
		}
		// Hub pull cursor for the spoke is caught up with hub catalog txns.
		var hubMax, hubCursor, hubOpen int64
		if err := h.pool.QueryRow(ctx, `
			SELECT coalesce((SELECT max(commit_no) FROM hs_txn
			                  WHERE channel = 'catalog' AND commit_no IS NOT NULL), 0),
			       coalesce((SELECT acked_no FROM hs_cursor
			                  WHERE peer = $1 AND channel = 'catalog'), 0),
			       (SELECT count(*) FROM hs_batch
			         WHERE peer = $1 AND channel = 'catalog'
			           AND status IN ('ready','sent','failed'))`, s.nodeID).Scan(&hubMax, &hubCursor, &hubOpen); err != nil {
			return fmt.Sprintf("hub read cursors for %s: %v", s.nodeID, err)
		}
		if hubMax == 0 || hubCursor != hubMax || hubOpen != 0 {
			return fmt.Sprintf("hub catalog cursor for %s=%d max=%d open=%d", s.nodeID, hubCursor, hubMax, hubOpen)
		}
	}
	return ""
}

func restoreAssertNoDuplicateApplied(t testing.TB, ctx context.Context, pool *pgxpool.Pool, what string) {
	t.Helper()
	var n int64
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM (
			SELECT peer, batch_id FROM hs_applied_batch
			 GROUP BY peer, batch_id HAVING count(*) > 1
		) d`).Scan(&n); err != nil {
		t.Fatalf("duplicate hs_applied_batch check on %s: %v", what, err)
	}
	if n != 0 {
		t.Fatalf("%s: hs_applied_batch has %d duplicate (peer, batch_id) pairs", what, n)
	}
}

func restoreRunNodeReload(t testing.TB, ctx context.Context, h *restoreHub, nodeID string) {
	t.Helper()
	if err := admin.ReloadNode(ctx, h.pool, nodeID); err != nil {
		t.Fatalf("admin.ReloadNode(%s): %v", nodeID, err)
	}
}

func restoreRunBackfill(t testing.TB, ctx context.Context, s *restoreSpoke, table string) admin.BackfillResult {
	t.Helper()
	res, err := admin.Backfill(ctx, s.pool, admin.BackfillOptions{Table: table})
	if err != nil {
		t.Fatalf("admin.Backfill %s on %s: %v", table, s.nodeID, err)
	}
	return res
}

func restoreWaitSpokePushDrained(t testing.TB, ctx context.Context, s *restoreSpoke, timeout time.Duration) {
	t.Helper()
	waitFor(t, timeout, fmt.Sprintf("%s push cursor drained", s.nodeID), func() (bool, error) {
		var maxNo, cursor, open int64
		err := s.pool.QueryRow(ctx, `
			SELECT coalesce((SELECT max(commit_no) FROM hs_txn
			                  WHERE channel = 'trading' AND commit_no IS NOT NULL), 0),
			       coalesce((SELECT acked_no FROM hs_cursor
			                  WHERE peer = 'hub' AND channel = 'trading'), 0),
			       (SELECT count(*) FROM hs_batch
			         WHERE peer = 'hub' AND channel = 'trading'
			           AND status IN ('ready','sent','failed'))`).Scan(&maxNo, &cursor, &open)
		if err != nil {
			return false, err
		}
		return maxNo > 0 && cursor == maxNo && open == 0, nil
	})
}

// restoreBroadcastConfigSync waits until the spoke has fetched the hub's
// config version and its capture triggers exist. The capture triggers were
// installed by the agent's config reconciliation.
func restoreWaitSpokeReady(t testing.TB, ctx context.Context, h *restoreHub, s *restoreSpoke, timeout time.Duration) {
	t.Helper()
	restoreWaitConfigSynced(t, ctx, s.pool, timeout)
	restoreWaitNodeActive(t, ctx, h.pool, s.nodeID, timeout)
	restoreWaitNodeActive(t, ctx, s.pool, s.nodeID, timeout)
}

func restoreStartAgentsAndWait(t testing.TB, ctx context.Context, h *restoreHub, spokes []*restoreSpoke, timeout time.Duration) {
	t.Helper()
	for _, s := range spokes {
		s.startAgent(t, h.url)
	}
	for _, s := range spokes {
		restoreWaitNodeActive(t, ctx, h.pool, s.nodeID, timeout)
	}
}

func restoreRequireErrIs(t testing.TB, err, target error, what string) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("%s: err = %v, want %v", what, err, target)
	}
}
