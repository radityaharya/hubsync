//go:build integration

package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/agent"
	"hubsync/internal/db"
	"hubsync/internal/hub"
	"hubsync/internal/outbox"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

const (
	loadTestToken  = "load-test-token-0123456789abcdef"
	loadTestToken2 = "load-test-token2-0123456789abcdef"

	loadProductDDL = `CREATE TABLE public.product (
		product_id int PRIMARY KEY,
		sku        text NOT NULL,
		name       text NOT NULL
	)`
	loadPriceDDL = `CREATE TABLE public.price (
		store_id   text NOT NULL,
		product_id int NOT NULL REFERENCES public.product (product_id) DEFERRABLE INITIALLY IMMEDIATE,
		price      numeric(14,2) NOT NULL,
		PRIMARY KEY (store_id, product_id)
	)`
)

func loadLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func loadExec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

func setupLoadSchema(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	loadExec(t, pool, loadProductDDL)
	loadExec(t, pool, loadPriceDDL)
}

func registerLoadConfig(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	loadExec(t, pool, `INSERT INTO hs_channel (channel, priority, max_rows) VALUES ('catalog', 10, 20000)`)
	loadExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES
		('public.product', 'catalog', 'row', ARRAY['product_id']),
		('public.price', 'catalog', 'row', ARRAY['store_id','product_id'])`)
	loadExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr) VALUES
		('public.product', 'hub', 'store', NULL),
		('public.price', 'hub', 'store', 'o.row_data->>''store_id'' = :target')`)
	loadExec(t, pool, `INSERT INTO hs_meta (key, value) VALUES ('config_version', '1')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
}

func insertLocalAgentNode(t *testing.T, pool *pgxpool.Pool, nodeID string) {
	t.Helper()
	loadExec(t, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES ($1, 'store', 'needs_load')
		ON CONFLICT (node_id) DO NOTHING`, nodeID)
}

func startLoadHub(t *testing.T, mutate func(*hub.Options)) (*hub.Server, *pgxpool.Pool, string) {
	t.Helper()
	pool := testutil.NewMigratedDB(t, "hub")
	srv, hubURL := startLoadHubOnPool(t, pool, mutate)
	return srv, pool, hubURL
}

func startLoadHubOnPool(t *testing.T, pool *pgxpool.Pool, mutate func(*hub.Options)) (*hub.Server, string) {
	t.Helper()
	ctx := context.Background()
	if _, err := admin.RegisterNode(ctx, pool, "hub", "hub", nil); err != nil && !errors.Is(err, admin.ErrNodeExists) {
		t.Fatalf("register hub node: %v", err)
	}
	pub, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen public: %v", err)
	}
	adm, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = pub.Close()
		t.Fatalf("listen admin: %v", err)
	}
	opts := hub.Options{
		NodeID:   "hub",
		Pool:     pool,
		Logger:   loadLogger(),
		Version:  "test",
		Registry: prometheus.NewRegistry(),
	}
	if mutate != nil {
		mutate(&opts)
	}
	srv, err := hub.New(opts)
	if err != nil {
		_ = pub.Close()
		_ = adm.Close()
		t.Fatalf("hub.New: %v", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(runCtx, pub, adm, nil) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("hub.Run: %v", err)
			}
		case <-time.After(20 * time.Second):
			t.Errorf("hub.Run did not stop")
		}
		_ = pub.Close()
		_ = adm.Close()
	})
	return srv, "http://" + pub.Addr().String()
}

func newLoadAgent(t *testing.T, hubURL string, pool *pgxpool.Pool, nodeID, token string, mod func(*agent.Options)) *agent.Agent {
	t.Helper()
	client, err := agent.NewHTTPClient("")
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}
	t.Cleanup(client.CloseIdleConnections)
	insertLocalAgentNode(t, pool, nodeID)
	o := agent.Options{
		NodeID:       nodeID,
		HubURL:       hubURL,
		Token:        token,
		HTTPClient:   client,
		Pool:         pool,
		Clock:        nil,
		Sleeper:      nil,
		Logger:       loadLogger(),
		Version:      "test",
		PollInterval: 25 * time.Millisecond,
		Registry:     prometheus.NewRegistry(),
	}
	if mod != nil {
		mod(&o)
	}
	a, err := agent.New(o)
	if err != nil {
		t.Fatalf("agent.New: %v", err)
	}
	return a
}

type runningAgent struct {
	cancel context.CancelFunc
	done   chan error
	once   sync.Once
}

func startLoadAgent(t *testing.T, a *agent.Agent) *runningAgent {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &runningAgent{cancel: cancel, done: make(chan error, 1)}
	go func() { r.done <- a.Run(ctx) }()
	t.Cleanup(func() {
		r.once.Do(func() {
			r.cancel()
			select {
			case err := <-r.done:
				if err != nil {
					t.Errorf("agent.Run: %v", err)
				}
			case <-time.After(15 * time.Second):
				t.Errorf("agent.Run did not stop")
			}
		})
	})
	return r
}

func waitForCondition(t *testing.T, timeout time.Duration, what string, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if f() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func nodeStatus(t *testing.T, pool *pgxpool.Pool, nodeID string) string {
	t.Helper()
	var status string
	if err := pool.QueryRow(context.Background(), `SELECT status FROM hs_node WHERE node_id = $1`, nodeID).Scan(&status); err != nil {
		t.Fatalf("read node %s status: %v", nodeID, err)
	}
	return status
}

func waitNodeStatus(t *testing.T, pool *pgxpool.Pool, nodeID, want string, timeout time.Duration) {
	t.Helper()
	waitForCondition(t, timeout, fmt.Sprintf("node %s status %s", nodeID, want), func() bool {
		return nodeStatus(t, pool, nodeID) == want
	})
}

func readTableMap(t *testing.T, pool *pgxpool.Pool, table string, keyCols []string) map[string]string {
	t.Helper()
	rows, err := pool.Query(context.Background(), "SELECT to_jsonb(t)::text FROM "+table+" t")
	if err != nil {
		t.Fatalf("read %s: %v", table, err)
	}
	defer rows.Close()
	out := make(map[string]string)
	for rows.Next() {
		var js string
		if err := rows.Scan(&js); err != nil {
			t.Fatalf("scan %s: %v", table, err)
		}
		var m map[string]json.RawMessage
		if err := json.Unmarshal([]byte(js), &m); err != nil {
			t.Fatalf("decode %s row: %v", table, err)
		}
		out[rowKey(m, keyCols)] = js
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows %s: %v", table, err)
	}
	return out
}

func rowKey(m map[string]json.RawMessage, cols []string) string {
	parts := make([]string, len(cols))
	for i, c := range cols {
		raw := m[c]
		var s string
		if err := json.Unmarshal(raw, &s); err == nil {
			parts[i] = s
		} else {
			parts[i] = strings.TrimSpace(string(raw))
		}
	}
	return strings.Join(parts, "|")
}

func copyMap(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func firstMapDiff(got, want map[string]string) string {
	for k, v := range want {
		gv, ok := got[k]
		if !ok {
			return fmt.Sprintf("missing key %q (want %s)", k, truncate(v, 120))
		}
		if gv != v {
			return fmt.Sprintf("key %q: got %s want %s", k, truncate(gv, 120), truncate(v, 120))
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			return fmt.Sprintf("unexpected key %q (row %s)", k, truncate(got[k], 120))
		}
	}
	return ""
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

func doHTTP(t *testing.T, method, rawURL, token, nodeID string, headers map[string]string, body string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, rawURL, strings.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if nodeID != "" {
		req.Header.Set("X-Node-Id", nodeID)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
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

func decodeEnvelope(t *testing.T, body []byte) wire.Envelope {
	t.Helper()
	var envl wire.Envelope
	if err := json.Unmarshal(body, &envl); err != nil {
		t.Fatalf("decode error envelope %q: %v", body, err)
	}
	return envl
}

func postLoadBegin(t *testing.T, baseURL, token, nodeID string) wire.LoadBeginResponse {
	t.Helper()
	code, _, body := doHTTP(t, http.MethodPost, baseURL+"/v1/load/begin", token, nodeID, nil, "")
	if code != http.StatusOK {
		t.Fatalf("begin status = %d: %s", code, body)
	}
	resp, err := wire.DecodeLoadBeginResponse(bytes.NewReader(body))
	if err != nil {
		t.Fatalf("decode begin: %v (%s)", err, body)
	}
	return *resp
}

func postLoadFinish(t *testing.T, baseURL, token, nodeID, loadID string) (int, []byte) {
	t.Helper()
	b, _ := json.Marshal(wire.LoadFinishRequest{LoadID: loadID})
	code, _, body := doHTTP(t, http.MethodPost, baseURL+"/v1/load/finish", token, nodeID, nil, string(b))
	return code, body
}

func idleInTxnCount(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `
		SELECT count(*) FROM pg_stat_activity
		 WHERE datname = current_database()
		   AND state = 'idle in transaction'
		   AND pid <> pg_backend_pid()`).Scan(&n); err != nil {
		t.Fatalf("pg_stat_activity: %v", err)
	}
	return n
}

// T-LOAD-1: a new spoke loads while the hub keeps writing. After the load the
// spoke equals the hub's state at the snapshot, the cursor is K, and nothing
// committed after K is present.
func TestTLOAD1_LoadWhileHubKeepsWriting(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, nil)
	spokePool := testutil.NewMigratedDB(t, "store1")
	setupLoadSchema(t, hubPool)
	setupLoadSchema(t, spokePool)
	registerLoadConfig(t, hubPool)

	// Base rows seeded before capture triggers so only later writes are in the
	// outbox; the expected snapshot is base + outbox rows with commit_no <= K.
	loadExec(t, hubPool, `INSERT INTO public.product (product_id, sku, name)
		SELECT g, 'sku-' || g, 'base-' || g FROM generate_series(1, 10000) g`)
	loadExec(t, hubPool, `INSERT INTO public.price (store_id, product_id, price)
		SELECT 'store1', g, (g % 1000)::numeric + 0.25 FROM generate_series(1, 10000) g`)
	loadExec(t, hubPool, `INSERT INTO public.price (store_id, product_id, price)
		SELECT 'store2', g, (g % 1000)::numeric + 0.50 FROM generate_series(1, 2000) g`)
	baseProduct := readTableMap(t, hubPool, "public.product", []string{"product_id"})
	basePrice := readTableMap(t, hubPool, "public.price", []string{"store_id", "product_id"})

	installer := admin.NewCaptureInstaller(hubPool)
	for _, table := range []string{"public.product", "public.price"} {
		if err := installer.Install(ctx, table); err != nil {
			t.Fatalf("capture install %s: %v", table, err)
		}
	}
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}

	writeOne := func(tx pgx.Tx, i int) error {
		id := 100001 + i%2000
		if _, err := tx.Exec(ctx, `INSERT INTO public.product (product_id, sku, name)
			VALUES ($1, 'wsku', $2)
			ON CONFLICT (product_id) DO UPDATE SET name = EXCLUDED.name`, id, fmt.Sprintf("w-%d", i)); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE public.product SET name = $1 WHERE product_id = $2`,
			fmt.Sprintf("upd-%d", i), 1+i%10000); err != nil {
			return err
		}
		price := fmt.Sprintf("%d.25", i%10000)
		if _, err := tx.Exec(ctx, `INSERT INTO public.price (store_id, product_id, price)
			VALUES ('store1', 1, $1)
			ON CONFLICT (store_id, product_id) DO UPDATE SET price = EXCLUDED.price`, price); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO public.price (store_id, product_id, price)
			VALUES ('store2', 1, $1)
			ON CONFLICT (store_id, product_id) DO UPDATE SET price = EXCLUDED.price`, price); err != nil {
			return err
		}
		return nil
	}

	writerCtx, cancelWriter := context.WithCancel(context.Background())
	var writerIters atomic.Int64
	var writerErr atomic.Value
	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for i := 0; ; i++ {
			select {
			case <-writerCtx.Done():
				return
			default:
			}
			if err := db.InTx(writerCtx, hubPool, func(tx pgx.Tx) error { return writeOne(tx, i) }); err != nil {
				if writerCtx.Err() == nil {
					writerErr.Store(err)
				}
				return
			}
			writerIters.Add(1)
			time.Sleep(3 * time.Millisecond)
		}
	}()
	stopWriter := func() {
		cancelWriter()
		writerWG.Wait()
		if err := writerErr.Load(); err != nil {
			t.Fatalf("hub writer failed: %v", err)
		}
	}
	t.Cleanup(stopWriter)
	waitForCondition(t, 5*time.Second, "hub writer to start", func() bool { return writerIters.Load() >= 2 })

	// Run Load directly rather than through Agent.Run: once a running agent
	// finishes the load it starts pull workers, which can apply post-snapshot
	// batches to the spoke while this test is still stopping the writer and
	// reading K, racing the snapshot comparison below.
	a := newLoadAgent(t, hubURL, spokePool, "store1", loadTestToken, nil)
	if err := a.Load(ctx); err != nil {
		t.Fatalf("Load: %v", err)
	}
	waitNodeStatus(t, hubPool, "store1", "active", 10*time.Second)
	waitNodeStatus(t, spokePool, "store1", "active", 10*time.Second)
	beforeStop := writerIters.Load()
	if beforeStop < 2 {
		t.Fatalf("writer iterations = %d", beforeStop)
	}
	stopWriter()

	var k int64
	if err := hubPool.QueryRow(ctx, `SELECT acked_no FROM hs_cursor WHERE peer = 'store1' AND channel = 'catalog'`).Scan(&k); err != nil {
		t.Fatalf("read hub cursor: %v", err)
	}
	if k <= 0 {
		t.Fatalf("cursor acked_no = %d, want > 0", k)
	}

	// One explicit write after the snapshot: its commit_no must be > K.
	loadExec(t, hubPool, `INSERT INTO public.product (product_id, sku, name) VALUES (999999, 'post', 'post-load')`)
	var maxNo int64
	if err := hubPool.QueryRow(ctx, `SELECT max(commit_no) FROM hs_txn WHERE channel = 'catalog' AND commit_no IS NOT NULL`).Scan(&maxNo); err != nil {
		t.Fatalf("max commit_no: %v", err)
	}
	if maxNo <= k {
		t.Fatalf("max commit_no = %d, want > K=%d", maxNo, k)
	}

	expectedProduct := copyMap(baseProduct)
	expectedPrice := make(map[string]string)
	for key, row := range basePrice {
		if strings.HasPrefix(key, "store1|") {
			expectedPrice[key] = row
		}
	}
	rows, err := hubPool.Query(ctx, `
		SELECT o.table_name, o.op, o.pk, o.row_data
		  FROM hs_txn t
		  JOIN hs_outbox o ON o.day = t.day AND o.txid = t.txid AND o.channel = t.channel
		 WHERE t.channel = 'catalog'
		   AND t.commit_no IS NOT NULL
		   AND t.commit_no <= $1
		   AND o.table_name IN ('public.product', 'public.price')
		 ORDER BY t.commit_no, o.seq`, k)
	if err != nil {
		t.Fatalf("read outbox <= K: %v", err)
	}
	defer rows.Close()
	replayed := 0
	for rows.Next() {
		var tableName, op string
		var pkRaw, rowRaw []byte
		if err := rows.Scan(&tableName, &op, &pkRaw, &rowRaw); err != nil {
			t.Fatalf("scan outbox: %v", err)
		}
		var pk map[string]json.RawMessage
		if err := json.Unmarshal(pkRaw, &pk); err != nil {
			t.Fatalf("decode pk: %v", err)
		}
		replayed++
		switch tableName {
		case "public.product":
			key := rowKey(pk, []string{"product_id"})
			if op == "D" {
				delete(expectedProduct, key)
			} else {
				expectedProduct[key] = string(rowRaw)
			}
		case "public.price":
			key := rowKey(pk, []string{"store_id", "product_id"})
			if strings.HasPrefix(key, "store1|") {
				if op == "D" {
					delete(expectedPrice, key)
				} else {
					expectedPrice[key] = string(rowRaw)
				}
			}
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("outbox rows: %v", err)
	}
	if replayed == 0 {
		t.Fatal("no outbox rows <= K to replay")
	}

	gotProduct := readTableMap(t, spokePool, "public.product", []string{"product_id"})
	gotPrice := readTableMap(t, spokePool, "public.price", []string{"store_id", "product_id"})
	if !maps.Equal(gotProduct, expectedProduct) {
		t.Fatalf("spoke product != expected snapshot at K=%d (got %d rows, want %d): %s",
			k, len(gotProduct), len(expectedProduct), firstMapDiff(gotProduct, expectedProduct))
	}
	if !maps.Equal(gotPrice, expectedPrice) {
		t.Fatalf("spoke price != expected snapshot at K=%d (got %d rows, want %d): %s",
			k, len(gotPrice), len(expectedPrice), firstMapDiff(gotPrice, expectedPrice))
	}
	if _, ok := gotProduct["999999"]; ok {
		t.Fatal("spoke contains post-load row with commit_no > K")
	}
	for key := range gotPrice {
		if !strings.HasPrefix(key, "store1|") {
			t.Fatalf("spoke price contains row for another store: %q", key)
		}
	}
}

// T-ROUTE-2 / load filter: store1 gets only its own price rows.
func TestTLOAD_FilterAppliesToNode(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, nil)
	spokePool := testutil.NewMigratedDB(t, "store1")
	setupLoadSchema(t, hubPool)
	setupLoadSchema(t, spokePool)
	registerLoadConfig(t, hubPool)
	loadExec(t, hubPool, `INSERT INTO public.product (product_id, sku, name) VALUES
		(1, 'sku-1', 'p1'), (2, 'sku-2', 'p2')`)
	loadExec(t, hubPool, `INSERT INTO public.price (store_id, product_id, price) VALUES
		('store1', 1, 10.00), ('store1', 2, 20.00),
		('store2', 1, 30.00), ('store2', 2, 40.00)`)
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	a := newLoadAgent(t, hubURL, spokePool, "store1", loadTestToken, nil)
	if err := a.Load(ctx); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if status := nodeStatus(t, hubPool, "store1"); status != "active" {
		t.Fatalf("hub node status = %q, want active", status)
	}
	if status := nodeStatus(t, spokePool, "store1"); status != "active" {
		t.Fatalf("spoke node status = %q, want active", status)
	}
	products := readTableMap(t, spokePool, "public.product", []string{"product_id"})
	if len(products) != 2 {
		t.Fatalf("spoke product rows = %d, want 2", len(products))
	}
	prices := readTableMap(t, spokePool, "public.price", []string{"store_id", "product_id"})
	if len(prices) != 2 {
		t.Fatalf("spoke price rows = %d, want 2 (store1 only): %v", len(prices), prices)
	}
	for key := range prices {
		if !strings.HasPrefix(key, "store1|") {
			t.Fatalf("unexpected price row %q on spoke", key)
		}
	}
	var acked int64
	if err := hubPool.QueryRow(ctx, `SELECT acked_no FROM hs_cursor WHERE peer = 'store1' AND channel = 'catalog'`).Scan(&acked); err != nil {
		t.Fatalf("cursor row missing: %v", err)
	}
	if acked != 0 {
		t.Fatalf("cursor acked_no = %d, want 0 without writes", acked)
	}
}

// A load filter over o.pk must see the table primary key, not NULL.
func TestTLOAD_PKFilterAppliesToNode(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, nil)
	spokePool := testutil.NewMigratedDB(t, "store1")
	setupLoadSchema(t, hubPool)
	setupLoadSchema(t, spokePool)
	registerLoadConfig(t, hubPool)
	loadExec(t, hubPool, `UPDATE hs_route SET filter_expr = 'o.pk->>''store_id'' = :target' WHERE table_name = 'public.price' AND from_group = 'hub'`)
	loadExec(t, hubPool, `INSERT INTO public.product (product_id, sku, name) VALUES
		(1, 'sku-1', 'p1'), (2, 'sku-2', 'p2')`)
	loadExec(t, hubPool, `INSERT INTO public.price (store_id, product_id, price) VALUES
		('store1', 1, 10.00), ('store1', 2, 20.00),
		('store2', 1, 30.00), ('store2', 2, 40.00)`)
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	a := newLoadAgent(t, hubURL, spokePool, "store1", loadTestToken, nil)
	if err := a.Load(ctx); err != nil {
		t.Fatalf("Load: %v", err)
	}
	prices := readTableMap(t, spokePool, "public.price", []string{"store_id", "product_id"})
	if len(prices) != 2 {
		t.Fatalf("spoke price rows = %d, want 2 (store1 only): %v", len(prices), prices)
	}
	for key := range prices {
		if !strings.HasPrefix(key, "store1|") {
			t.Fatalf("unexpected price row %q on spoke", key)
		}
	}
}

// A store initial load includes store->store relayed tables (and cursors for
// their channels) even without a hub->store route.
func TestTLOAD_StoreToStoreRelayTableAndCursor(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, nil)
	spokePool := testutil.NewMigratedDB(t, "store1")
	ddl := `CREATE TABLE public.shared (id int PRIMARY KEY, v text NOT NULL)`
	loadExec(t, hubPool, ddl)
	loadExec(t, spokePool, ddl)
	loadExec(t, hubPool, `INSERT INTO hs_channel (channel, priority, max_rows) VALUES ('catalog', 10, 20000)`)
	loadExec(t, hubPool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES
		('public.shared', 'catalog', 'row', ARRAY['id'])`)
	loadExec(t, hubPool, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr) VALUES
		('public.shared', 'store', 'hub', NULL),
		('public.shared', 'store', 'store', NULL)`)
	loadExec(t, hubPool, `INSERT INTO hs_meta (key, value) VALUES ('config_version', '1')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
	loadExec(t, hubPool, `INSERT INTO public.shared (id, v) VALUES (1, 'a'), (2, 'b')`)
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	a := newLoadAgent(t, hubURL, spokePool, "store1", loadTestToken, nil)
	if err := a.Load(ctx); err != nil {
		t.Fatalf("Load: %v", err)
	}
	got := readTableMap(t, spokePool, "public.shared", []string{"id"})
	if len(got) != 2 {
		t.Fatalf("spoke shared rows = %d, want 2 from store->store snapshot: %v", len(got), got)
	}
	var acked int64
	if err := hubPool.QueryRow(ctx, `SELECT acked_no FROM hs_cursor WHERE peer = 'store1' AND channel = 'catalog'`).Scan(&acked); err != nil {
		t.Fatalf("store->store channel cursor row missing: %v", err)
	}
	if acked != 0 {
		t.Fatalf("cursor acked_no = %d, want 0 without transactions", acked)
	}
}

type cutLoadTransport struct {
	base     http.RoundTripper
	cutAfter int64
	once     sync.Once
}

func (t *cutLoadTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if req.Method == http.MethodGet && strings.HasPrefix(req.URL.Path, "/v1/load/") {
		cut := false
		t.once.Do(func() { cut = true })
		if cut {
			resp.Body = &cutLoadBody{rc: resp.Body, left: t.cutAfter}
		}
	}
	return resp, nil
}

type cutLoadBody struct {
	rc      io.ReadCloser
	left    int64
	tripped bool
}

func (b *cutLoadBody) Read(p []byte) (int, error) {
	if b.tripped {
		return 0, io.ErrUnexpectedEOF
	}
	if b.left <= 0 {
		b.tripped = true
		return 0, io.ErrUnexpectedEOF
	}
	if int64(len(p)) > b.left {
		p = p[:b.left]
	}
	n, err := b.rc.Read(p)
	b.left -= int64(n)
	if err != nil {
		if errors.Is(err, io.EOF) && b.left > 0 {
			b.tripped = true
			return n, io.ErrUnexpectedEOF
		}
		return n, err
	}
	return n, nil
}

func (b *cutLoadBody) Close() error { return b.rc.Close() }

// An interrupted load leaves the spoke's old rows untouched (one local
// transaction), the hub node loading, and a second Load starts a new session
// and succeeds.
func TestTLOAD_InterruptedLoadRestarts(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, nil)
	spokePool := testutil.NewMigratedDB(t, "store1")
	setupLoadSchema(t, hubPool)
	setupLoadSchema(t, spokePool)
	registerLoadConfig(t, hubPool)
	loadExec(t, hubPool, `INSERT INTO public.product (product_id, sku, name) VALUES
		(1, 'sku-1', 'p1'), (2, 'sku-2', 'p2')`)
	loadExec(t, hubPool, `INSERT INTO public.price (store_id, product_id, price) VALUES
		('store1', 1, 10.00), ('store1', 2, 20.00)`)
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	// Old local content that must survive a failed load.
	loadExec(t, spokePool, `INSERT INTO public.product (product_id, sku, name) VALUES (999, 'old', 'old')`)
	loadExec(t, spokePool, `INSERT INTO public.price (store_id, product_id, price) VALUES ('store1', 999, 99.99)`)

	a := newLoadAgent(t, hubURL, spokePool, "store1", loadTestToken, func(o *agent.Options) {
		o.HTTPClient = &http.Client{Transport: &cutLoadTransport{base: o.HTTPClient.Transport, cutAfter: 8}}
	})
	if err := a.Load(ctx); err == nil {
		t.Fatal("first Load succeeded despite cut transport")
	}
	oldProducts := readTableMap(t, spokePool, "public.product", []string{"product_id"})
	if len(oldProducts) != 1 || !strings.Contains(oldProducts["999"], `"old"`) {
		t.Fatalf("spoke product changed after interrupted load: %v", oldProducts)
	}
	oldPrices := readTableMap(t, spokePool, "public.price", []string{"store_id", "product_id"})
	if len(oldPrices) != 1 || !strings.Contains(oldPrices["store1|999"], "99.99") {
		t.Fatalf("spoke price changed after interrupted load: %v", oldPrices)
	}
	if status := nodeStatus(t, hubPool, "store1"); status != "loading" {
		t.Fatalf("hub node status after interrupted load = %q, want loading", status)
	}
	if status := nodeStatus(t, spokePool, "store1"); status != "needs_load" {
		t.Fatalf("spoke local status after interrupted load = %q, want needs_load", status)
	}

	if err := a.Load(ctx); err != nil {
		t.Fatalf("second Load: %v", err)
	}
	if status := nodeStatus(t, hubPool, "store1"); status != "active" {
		t.Fatalf("hub node status after retry = %q, want active", status)
	}
	products := readTableMap(t, spokePool, "public.product", []string{"product_id"})
	if len(products) != 2 {
		t.Fatalf("spoke product rows = %d, want 2", len(products))
	}
	prices := readTableMap(t, spokePool, "public.price", []string{"store_id", "product_id"})
	if len(prices) != 2 {
		t.Fatalf("spoke price rows = %d, want 2", len(prices))
	}
}

func TestTLOAD_TruncateAllowedWhileApplying(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")
	loadExec(t, pool, loadProductDDL)
	loadExec(t, pool, `INSERT INTO hs_channel (channel, priority) VALUES ('catalog', 10)`)
	loadExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.product', 'catalog', 'row', ARRAY['product_id'])`)
	if err := admin.NewCaptureInstaller(pool).Install(ctx, "public.product"); err != nil {
		t.Fatalf("capture install: %v", err)
	}
	loadExec(t, pool, `INSERT INTO public.product (product_id, sku, name) VALUES (1, 's', 'n')`)
	if _, err := pool.Exec(ctx, `TRUNCATE TABLE public.product`); err == nil ||
		!strings.Contains(err.Error(), "TRUNCATE is not allowed") {
		t.Fatalf("TRUNCATE outside applying err = %v, want hs_block_truncate error", err)
	}
	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `TRUNCATE TABLE public.product`)
		return err
	})
	if err != nil {
		t.Fatalf("TRUNCATE while applying: %v", err)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM public.product`).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 0 {
		t.Fatalf("product rows after TRUNCATE = %d, want 0", count)
	}
	loadExec(t, pool, `INSERT INTO public.product (product_id, sku, name) VALUES (2, 's2', 'n2')`)
	if _, err := pool.Exec(ctx, `TRUNCATE TABLE public.product`); err == nil {
		t.Fatal("TRUNCATE succeeded after applying reset at commit")
	}
}

func TestTLOAD_BeginErrorsAndFinishIdempotency(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, func(o *hub.Options) { o.MaxConcurrentLoads = 1 })
	setupLoadSchema(t, hubPool)
	registerLoadConfig(t, hubPool)
	loadExec(t, hubPool, `INSERT INTO public.product (product_id, sku, name) VALUES (1, 's', 'n')`)
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store2", "store", loadTestToken2); err != nil {
		t.Fatalf("register store2: %v", err)
	}

	// Active node => 400 bad_batch "node already active".
	loadExec(t, hubPool, `UPDATE hs_node SET status = 'active' WHERE node_id = 'store1'`)
	code, _, body := doHTTP(t, http.MethodPost, hubURL+"/v1/load/begin", loadTestToken, "store1", nil, "")
	if code != http.StatusBadRequest {
		t.Fatalf("begin active status = %d, want 400: %s", code, body)
	}
	envl := decodeEnvelope(t, body)
	if envl.Error.Code != "bad_batch" || envl.Error.Message != "node already active" {
		t.Fatalf("begin active error = %+v", envl.Error)
	}

	loadExec(t, hubPool, `UPDATE hs_node SET status = 'needs_load' WHERE node_id = 'store1'`)
	begin1 := postLoadBegin(t, hubURL, loadTestToken, "store1")
	if begin1.LoadID == "" || begin1.Snapshot == "" {
		t.Fatalf("begin response = %+v", begin1)
	}
	if len(begin1.Tables) != 2 || begin1.Tables[0].Table != "public.price" || begin1.Tables[1].Table != "public.product" {
		t.Fatalf("begin tables = %+v", begin1.Tables)
	}
	if k, ok := begin1.Channels["catalog"]; !ok || k != 0 {
		t.Fatalf("begin channels = %v, want catalog:0", begin1.Channels)
	}
	if nodeStatus(t, hubPool, "store1") != "loading" {
		t.Fatalf("node status after begin = %q, want loading", nodeStatus(t, hubPool, "store1"))
	}

	// max_concurrent_loads=1 => second node gets 429 channel_busy retry 5s.
	code, hdr, body := doHTTP(t, http.MethodPost, hubURL+"/v1/load/begin", loadTestToken2, "store2", nil, "")
	if code != http.StatusTooManyRequests {
		t.Fatalf("begin busy status = %d, want 429: %s", code, body)
	}
	envl = decodeEnvelope(t, body)
	if envl.Error.Code != "channel_busy" || envl.Error.RetryAfterS != 5 {
		t.Fatalf("begin busy error = %+v", envl.Error)
	}
	if hdr.Get("Retry-After") != "5" {
		t.Fatalf("Retry-After = %q, want 5", hdr.Get("Retry-After"))
	}

	// Unknown table on the active session => 404 not_found.
	getURL := hubURL + "/v1/load/public.unknown?snapshot=" + url.QueryEscape(begin1.Snapshot)
	code, _, body = doHTTP(t, http.MethodGet, getURL, loadTestToken, "store1", map[string]string{"X-Load-Id": begin1.LoadID}, "")
	if code != http.StatusNotFound {
		t.Fatalf("unknown table status = %d, want 404: %s", code, body)
	}
	if envl := decodeEnvelope(t, body); envl.Error.Code != "not_found" {
		t.Fatalf("unknown table error = %+v", envl.Error)
	}

	// Finish is 200, then idempotent for a minute; unknown load_id is 404.
	if code, body := postLoadFinish(t, hubURL, loadTestToken, "store1", begin1.LoadID); code != http.StatusOK {
		t.Fatalf("finish status = %d: %s", code, body)
	}
	if code, body := postLoadFinish(t, hubURL, loadTestToken, "store1", begin1.LoadID); code != http.StatusOK {
		t.Fatalf("second finish status = %d, want 200: %s", code, body)
	}
	if code, _ := postLoadFinish(t, hubURL, loadTestToken, "store1", "no-such-load"); code != http.StatusNotFound {
		t.Fatalf("unknown finish status = %d, want 404", code)
	}
	if code, _ := postLoadFinish(t, hubURL, loadTestToken2, "store2", begin1.LoadID); code != http.StatusNotFound {
		t.Fatalf("wrong-node finish status = %d, want 404", code)
	}
	waitNodeStatus(t, hubPool, "store1", "active", 5*time.Second)
	var acked int64
	if err := hubPool.QueryRow(ctx, `SELECT acked_no FROM hs_cursor WHERE peer = 'store1' AND channel = 'catalog'`).Scan(&acked); err != nil {
		t.Fatalf("cursor for store1: %v", err)
	}
	if acked != begin1.Channels["catalog"] {
		t.Fatalf("cursor acked_no = %d, want %d", acked, begin1.Channels["catalog"])
	}

	// Capacity is free again after finish.
	begin2 := postLoadBegin(t, hubURL, loadTestToken2, "store2")
	if begin2.LoadID == "" {
		t.Fatal("store2 begin returned empty load_id")
	}
	if code, body := postLoadFinish(t, hubURL, loadTestToken2, "store2", begin2.LoadID); code != http.StatusOK {
		t.Fatalf("store2 finish status = %d: %s", code, body)
	}
}

func insertLoadTxn(t *testing.T, pool *pgxpool.Pool, channel string, commitNo int64) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed txn: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', $1, true)`,
		strconv.FormatInt(commitNo, 10)); err != nil {
		t.Fatalf("set commit_no: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO hs_txn (channel) VALUES ($1)`, channel); err != nil {
		t.Fatalf("insert hs_txn: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed txn: %v", err)
	}
}

// The initial load cursor must cover purged history for the channel:
// otherwise the first cut sees a delivery gap and marks the node needs_load
// forever. K = greatest(max retained commit_no, per-channel purge watermark).
func TestTLOAD_CursorCoversPurgeWatermark(t *testing.T) {
	cases := []struct {
		name       string
		seedTxns   []int64
		deleteTxns bool
		meta       map[string]string
		wantK      int64
	}{
		{
			name:       "all_txns_purged_with_watermark",
			seedTxns:   []int64{5, 7},
			deleteTxns: true,
			meta:       map[string]string{"purge_watermark": "1", "purge_watermark:catalog": "8"},
			wantK:      8,
		},
		{
			name:     "watermark_below_max_retained",
			seedTxns: []int64{20},
			meta:     map[string]string{"purge_watermark": "1", "purge_watermark:catalog": "8"},
			wantK:    20,
		},
		{
			name:     "sentinel_without_channel_watermark",
			seedTxns: []int64{12},
			meta:     map[string]string{"purge_watermark": "1"},
			wantK:    12,
		},
		{
			name:     "no_watermark",
			seedTxns: []int64{12},
			wantK:    12,
		},
		{
			name:     "malformed_watermark_ignored",
			seedTxns: []int64{12},
			meta:     map[string]string{"purge_watermark": "1", "purge_watermark:catalog": "not-a-number"},
			wantK:    12,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			_, hubPool, hubURL := startLoadHub(t, nil)
			setupLoadSchema(t, hubPool)
			registerLoadConfig(t, hubPool)
			for _, no := range tc.seedTxns {
				insertLoadTxn(t, hubPool, "catalog", no)
			}
			if tc.deleteTxns {
				loadExec(t, hubPool, `DELETE FROM hs_txn WHERE channel = 'catalog'`)
			}
			for k, v := range tc.meta {
				loadExec(t, hubPool, `INSERT INTO hs_meta (key, value) VALUES ($1, $2)`, k, v)
			}
			if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
				t.Fatalf("register store1: %v", err)
			}

			begin := postLoadBegin(t, hubURL, loadTestToken, "store1")
			if got := begin.Channels["catalog"]; got != tc.wantK {
				t.Fatalf("begin channel K = %d, want %d", got, tc.wantK)
			}
			if code, body := postLoadFinish(t, hubURL, loadTestToken, "store1", begin.LoadID); code != http.StatusOK {
				t.Fatalf("finish status = %d: %s", code, body)
			}
			waitNodeStatus(t, hubPool, "store1", "active", 5*time.Second)

			var acked int64
			if err := hubPool.QueryRow(ctx,
				`SELECT acked_no FROM hs_cursor WHERE peer = 'store1' AND channel = 'catalog'`).Scan(&acked); err != nil {
				t.Fatalf("read cursor: %v", err)
			}
			if acked != tc.wantK {
				t.Fatalf("cursor acked_no = %d, want %d", acked, tc.wantK)
			}
			gap, err := outbox.ReadGap(ctx, hubPool, "store1", "catalog")
			if err != nil {
				t.Fatalf("ReadGap: %v", err)
			}
			if gap.Gapped() {
				t.Fatalf("gap after load = %+v, want not gapped", gap)
			}
			c := outbox.New(outbox.Options{Pool: hubPool})
			if _, err := c.Next(ctx, "store1", "catalog"); err != nil {
				t.Fatalf("Next after load: %v", err)
			}
			if status := nodeStatus(t, hubPool, "store1"); status != "active" {
				t.Fatalf("node status after Next = %q, want active", status)
			}
		})
	}
}

func TestTLOAD_SnapshotReleasedOnFinishAndTTL(t *testing.T) {
	_, hubPool, hubURL := startLoadHub(t, func(o *hub.Options) { o.LoadTTL = 400 * time.Millisecond })
	setupLoadSchema(t, hubPool)
	registerLoadConfig(t, hubPool)
	loadExec(t, hubPool, `INSERT INTO public.product (product_id, sku, name) VALUES (1, 's', 'n')`)
	if err := admin.RegisterNodeWithToken(context.Background(), hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}

	begin1 := postLoadBegin(t, hubURL, loadTestToken, "store1")
	waitForCondition(t, 3*time.Second, "held snapshot after begin", func() bool { return idleInTxnCount(t, hubPool) == 1 })
	if code, body := postLoadFinish(t, hubURL, loadTestToken, "store1", begin1.LoadID); code != http.StatusOK {
		t.Fatalf("finish status = %d: %s", code, body)
	}
	waitForCondition(t, 3*time.Second, "snapshot released after finish", func() bool { return idleInTxnCount(t, hubPool) == 0 })

	// Second load abandoned without finish; TTL janitor must release it.
	loadExec(t, hubPool, `UPDATE hs_node SET status = 'loading' WHERE node_id = 'store1'`)
	begin2 := postLoadBegin(t, hubURL, loadTestToken, "store1")
	waitForCondition(t, 3*time.Second, "held snapshot for second load", func() bool { return idleInTxnCount(t, hubPool) == 1 })
	waitForCondition(t, 8*time.Second, "snapshot released after TTL", func() bool { return idleInTxnCount(t, hubPool) == 0 })
	if status := nodeStatus(t, hubPool, "store1"); status != "loading" {
		t.Fatalf("hub node status after TTL = %q, want loading", status)
	}
	if code, _ := postLoadFinish(t, hubURL, loadTestToken, "store1", begin2.LoadID); code != http.StatusNotFound {
		t.Fatalf("finish expired load status = %d, want 404", code)
	}
	if code, _ := postLoadFinish(t, hubURL, loadTestToken, "store1", begin1.LoadID); code != http.StatusOK {
		t.Fatalf("idempotent finish of first load status = %d, want 200", code)
	}
}

func registerLoadSharedConfig(t *testing.T, hubPool *pgxpool.Pool) {
	t.Helper()
	loadExec(t, hubPool, `INSERT INTO hs_channel (channel, priority, max_rows) VALUES ('catalog', 10, 20000)`)
	loadExec(t, hubPool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES
		('public.shared', 'catalog', 'row', ARRAY['id'])`)
	loadExec(t, hubPool, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr) VALUES
		('public.shared', 'store', 'hub', NULL),
		('public.shared', 'store', 'store', NULL)`)
	loadExec(t, hubPool, `INSERT INTO hs_meta (key, value) VALUES ('config_version', '1')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
}

func createLoadSharedTable(t *testing.T, pools ...*pgxpool.Pool) {
	t.Helper()
	const ddl = `CREATE TABLE public.shared (id int PRIMARY KEY, v text NOT NULL)`
	for _, pool := range pools {
		loadExec(t, pool, ddl)
	}
}

// H1: a store-pending local write to a store->store shared table must survive
// an initial load. The hub accepts the push while the node is needs_load, the
// agent drains its outbox under the table lock before taking the snapshot, and
// the loaded snapshot then contains the local write for this spoke and every
// other store.
func TestTLOAD_LoadDrainsLocalSharedTableWrites(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, nil)
	store1 := testutil.NewMigratedDB(t, "store1")
	store2 := testutil.NewMigratedDB(t, "store2")
	createLoadSharedTable(t, hubPool, store1, store2)
	registerLoadSharedConfig(t, hubPool)
	loadExec(t, hubPool, `INSERT INTO public.shared (id, v) VALUES (1, 'hub')`)
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store2", "store", loadTestToken2); err != nil {
		t.Fatalf("register store2: %v", err)
	}

	a2 := newLoadAgent(t, hubURL, store2, "store2", loadTestToken2, nil)
	if err := a2.Load(ctx); err != nil {
		t.Fatalf("store2 Load: %v", err)
	}
	if status := nodeStatus(t, hubPool, "store2"); status != "active" {
		t.Fatalf("store2 status = %q, want active", status)
	}

	a1 := newLoadAgent(t, hubURL, store1, "store1", loadTestToken, nil)
	if err := a1.SyncConfig(ctx); err != nil {
		t.Fatalf("store1 SyncConfig: %v", err)
	}
	// Local captured write while store1 is still needs_load; nothing pushes it
	// because the agent's workers are not running.
	loadExec(t, store1, `INSERT INTO public.shared (id, v) VALUES (2, 'local')`)
	var pending int
	if err := store1.QueryRow(ctx, `SELECT count(*) FROM hs_txn WHERE commit_no IS NOT NULL`).Scan(&pending); err != nil {
		t.Fatalf("count pending store1 txns: %v", err)
	}
	if pending != 1 {
		t.Fatalf("store1 pending txns = %d, want 1", pending)
	}
	if got := readTableMap(t, hubPool, "public.shared", []string{"id"}); len(got) != 1 {
		t.Fatalf("hub rows before load = %d, want 1", len(got))
	}

	if err := a1.Load(ctx); err != nil {
		t.Fatalf("store1 Load: %v", err)
	}
	if status := nodeStatus(t, hubPool, "store1"); status != "active" {
		t.Fatalf("store1 hub status = %q, want active", status)
	}
	if status := nodeStatus(t, store1, "store1"); status != "active" {
		t.Fatalf("store1 local status = %q, want active", status)
	}
	if err := store1.QueryRow(ctx, `SELECT count(*) FROM hs_txn t
		WHERE t.commit_no IS NOT NULL
		  AND t.commit_no > COALESCE((SELECT c.acked_no FROM hs_cursor c
			WHERE c.peer = 'hub' AND c.channel = t.channel), 0)`).Scan(&pending); err != nil {
		t.Fatalf("count store1 pending txns after load: %v", err)
	}
	if pending != 0 {
		t.Fatalf("store1 pending txns after load = %d, want 0", pending)
	}
	want := map[string]string{"1": `"hub"`, "2": `"local"`}
	for name, pool := range map[string]*pgxpool.Pool{"hub": hubPool, "store1": store1} {
		got := readTableMap(t, pool, "public.shared", []string{"id"})
		if len(got) != len(want) {
			t.Fatalf("%s shared rows after load = %v, want local write kept", name, got)
		}
		for key, expect := range want {
			if !strings.Contains(got[key], expect) {
				t.Fatalf("%s shared row %s = %s, want value %s", name, key, got[key], expect)
			}
		}
	}

	// The hub relayed store1's pushed row for store2; pulling it converges.
	if _, err := a2.PullChannel(ctx, "catalog"); err != nil {
		t.Fatalf("store2 PullChannel: %v", err)
	}
	store2Rows := readTableMap(t, store2, "public.shared", []string{"id"})
	if len(store2Rows) != len(want) || !strings.Contains(store2Rows["2"], `"local"`) {
		t.Fatalf("store2 shared rows = %v, want local write relayed", store2Rows)
	}
	hubRows := readTableMap(t, hubPool, "public.shared", []string{"id"})
	if !maps.Equal(hubRows, store2Rows) {
		t.Fatalf("hub and store2 diverged: hub=%v store2=%v", hubRows, store2Rows)
	}
}

type failLoadPushTransport struct {
	base http.RoundTripper
}

func (t *failLoadPushTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodPost && strings.HasPrefix(req.URL.Path, "/v1/push") {
		return &http.Response{
			StatusCode: http.StatusInternalServerError,
			Status:     "500 Internal Server Error",
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(`{"error":{"code":"unavailable","message":"injected"}}`)),
			Request:    req,
		}, nil
	}
	return t.base.RoundTrip(req)
}

// A failed drain aborts the load before the local transaction truncates
// anything: the spoke keeps its row and outbox, and a later load retries.
func TestTLOAD_DrainFailureAbortsBeforeTruncate(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, nil)
	store1 := testutil.NewMigratedDB(t, "store1")
	createLoadSharedTable(t, hubPool, store1)
	registerLoadSharedConfig(t, hubPool)
	loadExec(t, hubPool, `INSERT INTO public.shared (id, v) VALUES (1, 'hub')`)
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}

	seed := newLoadAgent(t, hubURL, store1, "store1", loadTestToken, nil)
	if err := seed.SyncConfig(ctx); err != nil {
		t.Fatalf("SyncConfig: %v", err)
	}
	loadExec(t, store1, `INSERT INTO public.shared (id, v) VALUES (2, 'local')`)

	a := newLoadAgent(t, hubURL, store1, "store1", loadTestToken, func(o *agent.Options) {
		o.HTTPClient = &http.Client{Transport: &failLoadPushTransport{base: o.HTTPClient.Transport}}
	})
	if err := a.Load(ctx); err == nil {
		t.Fatal("Load succeeded despite injected push failure")
	}
	got := readTableMap(t, store1, "public.shared", []string{"id"})
	if len(got) != 1 || !strings.Contains(got["2"], `"local"`) {
		t.Fatalf("store1 shared rows after failed drain = %v, want local row 2 intact", got)
	}
	if status := nodeStatus(t, hubPool, "store1"); status != "needs_load" {
		t.Fatalf("hub status after failed drain = %q, want needs_load", status)
	}
	var pending int
	if err := store1.QueryRow(ctx, `SELECT count(*) FROM hs_txn WHERE commit_no IS NOT NULL`).Scan(&pending); err != nil {
		t.Fatalf("count pending txns: %v", err)
	}
	if pending != 1 {
		t.Fatalf("store1 pending txns after failed drain = %d, want 1", pending)
	}

	retry := newLoadAgent(t, hubURL, store1, "store1", loadTestToken, nil)
	if err := retry.Load(ctx); err != nil {
		t.Fatalf("retry Load: %v", err)
	}
	for name, pool := range map[string]*pgxpool.Pool{"hub": hubPool, "store1": store1} {
		got := readTableMap(t, pool, "public.shared", []string{"id"})
		if len(got) != 2 || !strings.Contains(got["2"], `"local"`) {
			t.Fatalf("%s shared rows after retry load = %v, want rows 1 and 2", name, got)
		}
	}
}

func registerLoadSharedPlusLocalOnlyConfig(t *testing.T, hubPool *pgxpool.Pool) {
	t.Helper()
	loadExec(t, hubPool, `INSERT INTO hs_channel (channel, priority, max_rows) VALUES ('catalog', 10, 20000)`)
	loadExec(t, hubPool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES
		('public.shared', 'catalog', 'row', ARRAY['id']),
		('public.local_only', 'catalog', 'row', ARRAY['id'])`)
	loadExec(t, hubPool, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr) VALUES
		('public.shared', 'store', 'hub', NULL),
		('public.shared', 'store', 'store', NULL),
		('public.local_only', 'store', 'hub', NULL)`)
	loadExec(t, hubPool, `INSERT INTO hs_meta (key, value) VALUES ('config_version', '1')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
}

// A channel can carry both a loaded shared table and a store->hub-only table
// that application writers keep writing during the load. The loader must
// drain the loaded table's local writes to a bounded cutoff instead of
// chasing the continuously growing channel while holding ACCESS EXCLUSIVE
// locks on the loaded table. After the load, new writes to the shared table
// are captured and pushed normally.
func TestTLOAD_LoadWithContinuousWriterOnSameChannelCompletes(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, nil)
	store1 := testutil.NewMigratedDB(t, "store1")
	createLoadSharedTable(t, hubPool, store1)
	const localOnlyDDL = `CREATE TABLE public.local_only (id int PRIMARY KEY, v text NOT NULL)`
	loadExec(t, hubPool, localOnlyDDL)
	loadExec(t, store1, localOnlyDDL)
	registerLoadSharedPlusLocalOnlyConfig(t, hubPool)
	loadExec(t, hubPool, `INSERT INTO public.shared (id, v) VALUES (1, 'hub')`)
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	a := newLoadAgent(t, hubURL, store1, "store1", loadTestToken, nil)
	if err := a.SyncConfig(ctx); err != nil {
		t.Fatalf("SyncConfig: %v", err)
	}
	// Local write to the loaded shared table; pending until the load drains it.
	loadExec(t, store1, `INSERT INTO public.shared (id, v) VALUES (2, 'local')`)

	writerCtx, cancelWriter := context.WithCancel(ctx)
	var writerWG sync.WaitGroup
	var writerIters atomic.Int64
	var writerErr atomic.Value
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for i := 0; ; i++ {
			if writerCtx.Err() != nil {
				return
			}
			if _, err := store1.Exec(writerCtx,
				`INSERT INTO public.local_only (id, v) VALUES ($1, 'live')`, 100000+i); err != nil {
				if writerCtx.Err() == nil {
					writerErr.Store(err)
				}
				return
			}
			writerIters.Add(1)
			time.Sleep(time.Millisecond)
		}
	}()
	waitForCondition(t, 5*time.Second, "same-channel writer to start", func() bool {
		return writerIters.Load() >= 2
	})

	loadCtx, cancelLoad := context.WithTimeout(ctx, 15*time.Second)
	started := time.Now()
	err := a.Load(loadCtx)
	elapsed := time.Since(started)
	cancelLoad()
	if err != nil {
		cancelWriter()
		writerWG.Wait()
		t.Fatalf("Load with continuous same-channel writer: %v (after %s)", err, elapsed)
	}
	if elapsed > 10*time.Second {
		cancelWriter()
		writerWG.Wait()
		t.Fatalf("Load took %s with a continuous same-channel writer, want under 10s", elapsed)
	}
	cancelWriter()
	writerWG.Wait()
	if err := writerErr.Load(); err != nil {
		t.Fatalf("writer failed: %v", err)
	}
	if status := nodeStatus(t, hubPool, "store1"); status != "active" {
		t.Fatalf("hub store1 status = %q, want active", status)
	}
	if status := nodeStatus(t, store1, "store1"); status != "active" {
		t.Fatalf("local store1 status = %q, want active", status)
	}

	want := map[string]string{"1": `"hub"`, "2": `"local"`}
	for name, pool := range map[string]*pgxpool.Pool{"hub": hubPool, "store1": store1} {
		got := readTableMap(t, pool, "public.shared", []string{"id"})
		if len(got) != len(want) {
			t.Fatalf("%s shared rows after load = %v, want hub and drained local write", name, got)
		}
		for key, expect := range want {
			if !strings.Contains(got[key], expect) {
				t.Fatalf("%s shared row %s = %s, want value %s", name, key, got[key], expect)
			}
		}
	}

	// A post-load application write to the shared table is captured and
	// pushed normally once the writer on the other table has stopped.
	loadExec(t, store1, `INSERT INTO public.shared (id, v) VALUES (3, 'post')`)
	var captured int
	if err := store1.QueryRow(ctx, `SELECT count(*) FROM hs_outbox
		WHERE table_name = 'public.shared' AND pk->>'id' = '3'`).Scan(&captured); err != nil {
		t.Fatalf("count captured post-load shared row: %v", err)
	}
	if captured != 1 {
		t.Fatalf("captured post-load shared row count = %d, want 1", captured)
	}
	if _, err := a.PushChannel(ctx, "catalog"); err != nil {
		t.Fatalf("post-load PushChannel: %v", err)
	}
	hubShared := readTableMap(t, hubPool, "public.shared", []string{"id"})
	if !strings.Contains(hubShared["3"], `"post"`) {
		t.Fatalf("hub shared row 3 = %s, want post-load write pushed", hubShared["3"])
	}
}

// The drain cutoff counts only transactions touching the tables the load will
// replace. A pile of uncommitted-to-hub transactions for a store->hub-only
// table on the same channel must not raise the cutoff or be pushed under the
// locked drain; the loaded table's local write is still pushed before the
// snapshot and the non-loaded backlog stays in the local outbox.
func TestTLOAD_DrainCutoffIgnoresNonLoadedTableBacklog(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, nil)
	store1 := testutil.NewMigratedDB(t, "store1")
	createLoadSharedTable(t, hubPool, store1)
	const localOnlyDDL = `CREATE TABLE public.local_only (id int PRIMARY KEY, v text NOT NULL)`
	loadExec(t, hubPool, localOnlyDDL)
	loadExec(t, store1, localOnlyDDL)
	// One transaction per batch so the cutoff is observable in the cursor:
	// pushing a batch covers exactly one transaction on this channel.
	loadExec(t, hubPool, `INSERT INTO hs_channel (channel, priority, max_rows) VALUES ('catalog', 10, 1)`)
	loadExec(t, hubPool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES
		('public.shared', 'catalog', 'row', ARRAY['id']),
		('public.local_only', 'catalog', 'row', ARRAY['id'])`)
	loadExec(t, hubPool, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr) VALUES
		('public.shared', 'store', 'hub', NULL),
		('public.shared', 'store', 'store', NULL),
		('public.local_only', 'store', 'hub', NULL)`)
	loadExec(t, hubPool, `INSERT INTO hs_meta (key, value) VALUES ('config_version', '1')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
	loadExec(t, hubPool, `INSERT INTO public.shared (id, v) VALUES (1, 'hub')`)
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	a := newLoadAgent(t, hubURL, store1, "store1", loadTestToken, nil)
	if err := a.SyncConfig(ctx); err != nil {
		t.Fatalf("SyncConfig: %v", err)
	}
	loadExec(t, store1, `INSERT INTO public.shared (id, v) VALUES (2, 'local')`)
	const nonLoadedTxns = 25
	for i := range nonLoadedTxns {
		loadExec(t, store1, `INSERT INTO public.local_only (id, v) VALUES ($1, 'only')`, 1000+i)
	}
	var sharedCommit, maxCommit int64
	if err := store1.QueryRow(ctx, `
		SELECT
		  COALESCE(max(t.commit_no) FILTER (WHERE o.table_name = 'public.shared'), 0),
		  max(t.commit_no)
		  FROM hs_txn t
		  JOIN hs_outbox o ON o.day = t.day AND o.txid = t.txid AND o.channel = t.channel
		 WHERE t.channel = 'catalog' AND t.commit_no IS NOT NULL`).Scan(&sharedCommit, &maxCommit); err != nil {
		t.Fatalf("read local commit numbers: %v", err)
	}
	if sharedCommit <= 0 || maxCommit <= sharedCommit {
		t.Fatalf("seed commit numbers shared=%d max=%d, want shared > 0 and max > shared", sharedCommit, maxCommit)
	}

	if err := a.Load(ctx); err != nil {
		t.Fatalf("Load: %v", err)
	}
	var acked int64
	if err := store1.QueryRow(ctx, `
		SELECT COALESCE((SELECT acked_no FROM hs_cursor WHERE peer = 'hub' AND channel = 'catalog'), 0)`).
		Scan(&acked); err != nil {
		t.Fatalf("read local cursor: %v", err)
	}
	if acked != sharedCommit {
		t.Fatalf("local cursor after load = %d, want %d (only the loaded-table transaction)", acked, sharedCommit)
	}
	var pending int
	if err := store1.QueryRow(ctx, `
		SELECT count(*) FROM hs_txn
		 WHERE channel = 'catalog' AND commit_no IS NOT NULL AND commit_no > $1`, acked).Scan(&pending); err != nil {
		t.Fatalf("count pending local txns: %v", err)
	}
	if pending != nonLoadedTxns {
		t.Fatalf("pending local txns after load = %d, want %d non-loaded txns left in the outbox", pending, nonLoadedTxns)
	}
	var nonLoadedOnHub int
	if err := hubPool.QueryRow(ctx, `SELECT count(*) FROM public.local_only`).Scan(&nonLoadedOnHub); err != nil {
		t.Fatalf("count hub local_only rows: %v", err)
	}
	if nonLoadedOnHub != 0 {
		t.Fatalf("hub local_only rows after load = %d, want 0 (non-loaded backlog must not be pushed)", nonLoadedOnHub)
	}
	want := map[string]string{"1": `"hub"`, "2": `"local"`}
	for name, pool := range map[string]*pgxpool.Pool{"hub": hubPool, "store1": store1} {
		got := readTableMap(t, pool, "public.shared", []string{"id"})
		if len(got) != len(want) {
			t.Fatalf("%s shared rows after load = %v, want hub and drained local write", name, got)
		}
		for key, expect := range want {
			if !strings.Contains(got[key], expect) {
				t.Fatalf("%s shared row %s = %s, want value %s", name, key, got[key], expect)
			}
		}
	}
}

// A conflicting lock on a loaded table must make LOCK TABLE time out (not
// queue behind the reader indefinitely) and abort the load before any local
// row is truncated; after the lock is released the load succeeds.
func TestTLOAD_LockTimeoutAbortsBeforeTruncateAndRetries(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, nil)
	store1 := testutil.NewMigratedDB(t, "store1")
	createLoadSharedTable(t, hubPool, store1)
	registerLoadSharedConfig(t, hubPool)
	loadExec(t, hubPool, `INSERT INTO public.shared (id, v) VALUES (1, 'hub')`)
	// Seed a local row before capture triggers exist, so the failed load has
	// local data that must survive; pre-drain has nothing to push.
	loadExec(t, store1, `INSERT INTO public.shared (id, v) VALUES (2, 'local')`)
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	a := newLoadAgent(t, hubURL, store1, "store1", loadTestToken, nil)
	if err := a.SyncConfig(ctx); err != nil {
		t.Fatalf("SyncConfig: %v", err)
	}

	conn, err := store1.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire blocker conn: %v", err)
	}
	blockerTx, err := conn.Begin(ctx)
	if err != nil {
		conn.Release()
		t.Fatalf("begin blocker tx: %v", err)
	}
	release := func() {
		_ = blockerTx.Rollback(ctx)
		conn.Release()
	}
	if _, err := blockerTx.Exec(ctx, `LOCK TABLE public.shared IN ACCESS SHARE MODE`); err != nil {
		release()
		t.Fatalf("take conflicting lock: %v", err)
	}

	loadCtx, cancelLoad := context.WithTimeout(ctx, 15*time.Second)
	started := time.Now()
	loadErr := a.Load(loadCtx)
	elapsed := time.Since(started)
	cancelLoad()
	if loadErr == nil {
		release()
		t.Fatal("Load succeeded while a conflicting lock was held")
	}
	var pgErr *pgconn.PgError
	if !errors.As(loadErr, &pgErr) || pgErr.Code != "55P03" {
		release()
		t.Fatalf("Load error = %v, want SQLSTATE 55P03 lock_not_available", loadErr)
	}
	if elapsed > 10*time.Second {
		release()
		t.Fatalf("Load lock timeout took %s, want prompt (about 2s)", elapsed)
	}
	localRows := readTableMap(t, store1, "public.shared", []string{"id"})
	if len(localRows) != 1 || !strings.Contains(localRows["2"], `"local"`) {
		release()
		t.Fatalf("local shared rows after lock-timeout load = %v, want local row intact", localRows)
	}
	if status := nodeStatus(t, hubPool, "store1"); status != "needs_load" {
		release()
		t.Fatalf("hub status after lock-timeout load = %q, want needs_load", status)
	}

	release()
	if err := a.Load(ctx); err != nil {
		t.Fatalf("Load after releasing conflicting lock: %v", err)
	}
	if status := nodeStatus(t, hubPool, "store1"); status != "active" {
		t.Fatalf("hub status after retry load = %q, want active", status)
	}
	localAfter := readTableMap(t, store1, "public.shared", []string{"id"})
	if len(localAfter) != 1 || !strings.Contains(localAfter["1"], `"hub"`) {
		t.Fatalf("local shared rows after retry load = %v, want hub snapshot", localAfter)
	}
}

// lock_timeout bounds only LOCK TABLE: deferred FK checks at commit may wait
// on a referenced non-loaded table longer than the 2s lock timeout without
// failing with 55P03.
func TestTLOAD_LockTimeoutResetBeforeCommitChecks(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, nil)
	store1 := testutil.NewMigratedDB(t, "store1")
	const ddl = `
		CREATE TABLE public.parent (
			id int PRIMARY KEY,
			v  text NOT NULL
		);
		CREATE TABLE public.child (
			id        int PRIMARY KEY,
			parent_id int NOT NULL REFERENCES public.parent (id) DEFERRABLE INITIALLY IMMEDIATE,
			v         text NOT NULL
		)`
	for _, pool := range []*pgxpool.Pool{hubPool, store1} {
		loadExec(t, pool, ddl)
	}
	loadExec(t, hubPool, `INSERT INTO hs_channel (channel, priority, max_rows) VALUES ('catalog', 10, 20000)`)
	loadExec(t, hubPool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES
		('public.child', 'catalog', 'row', ARRAY['id'])`)
	loadExec(t, hubPool, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr) VALUES
		('public.child', 'hub', 'store', NULL)`)
	loadExec(t, hubPool, `INSERT INTO hs_meta (key, value) VALUES ('config_version', '1')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
	loadExec(t, hubPool, `INSERT INTO public.parent (id, v) VALUES (1, 'parent')`)
	loadExec(t, hubPool, `INSERT INTO public.child (id, parent_id, v) VALUES (1, 1, 'hub-child')`)
	// The referenced parent is not loaded (only child is in the route) and
	// already exists locally, as a store-owned/reference table would.
	loadExec(t, store1, `INSERT INTO public.parent (id, v) VALUES (1, 'local-parent')`)
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	a := newLoadAgent(t, hubURL, store1, "store1", loadTestToken, nil)
	if err := a.SyncConfig(ctx); err != nil {
		t.Fatalf("SyncConfig: %v", err)
	}

	conn, err := store1.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire blocker conn: %v", err)
	}
	blockerTx, err := conn.Begin(ctx)
	if err != nil {
		conn.Release()
		t.Fatalf("begin blocker tx: %v", err)
	}
	released := false
	release := func() {
		if released {
			return
		}
		released = true
		_ = blockerTx.Rollback(context.Background())
		conn.Release()
	}
	defer release()
	if _, err := blockerTx.Exec(ctx, `SELECT * FROM public.parent WHERE id = 1 FOR UPDATE`); err != nil {
		release()
		t.Fatalf("lock parent row: %v", err)
	}

	loadDone := make(chan error, 1)
	go func() {
		loadDone <- a.Load(ctx)
	}()
	deadline := time.Now().Add(5 * time.Second)
	waiting := 0
	for {
		if err := store1.QueryRow(ctx, `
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
			release()
			t.Fatal("load never waited on the parent row lock")
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Hold past the 2s lock_timeout: with the timeout still active on the
	// transaction, the deferred FK check at commit would fail with 55P03.
	time.Sleep(2500 * time.Millisecond)
	release()

	select {
	case err := <-loadDone:
		if err != nil {
			t.Fatalf("Load failed while commit waited on a referenced table: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Load did not finish after releasing the parent row lock")
	}
	if status := nodeStatus(t, hubPool, "store1"); status != "active" {
		t.Fatalf("hub status after load = %q, want active", status)
	}
	got := readTableMap(t, store1, "public.child", []string{"id"})
	if len(got) != 1 || !strings.Contains(got["1"], `"hub-child"`) {
		t.Fatalf("store child rows after load = %v, want hub snapshot", got)
	}
}

// An operator reload with skip-outbox-drain advertises a hello directive that
// makes the agent load without draining a stuck local outbox; load finish
// consumes the override. A normal reload clears any stale override.
func TestTLOAD_SkipOutboxDrainOverride(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, nil)
	store1 := testutil.NewMigratedDB(t, "store1")
	createLoadSharedTable(t, hubPool, store1)
	registerLoadSharedConfig(t, hubPool)
	loadExec(t, hubPool, `INSERT INTO public.shared (id, v) VALUES (1, 'hub')`)
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	a := newLoadAgent(t, hubURL, store1, "store1", loadTestToken, func(o *agent.Options) {
		o.HTTPClient = &http.Client{Transport: &failLoadPushTransport{base: o.HTTPClient.Transport}}
	})
	if err := a.SyncConfig(ctx); err != nil {
		t.Fatalf("SyncConfig: %v", err)
	}
	loadExec(t, store1, `INSERT INTO public.shared (id, v) VALUES (2, 'local')`)

	if err := admin.ReloadNodeWithOptions(ctx, hubPool, "store1", admin.ReloadOptions{SkipOutboxDrain: true}); err != nil {
		t.Fatalf("ReloadNodeWithOptions skip: %v", err)
	}
	hello, err := a.Hello(ctx)
	if err != nil {
		t.Fatalf("Hello with skip override: %v", err)
	}
	gotSkip := false
	for _, d := range hello.Directives {
		if d == "skip_outbox_drain" {
			gotSkip = true
		}
	}
	if !gotSkip {
		t.Fatalf("hello directives = %v, want skip_outbox_drain", hello.Directives)
	}

	// Run would drain and fail on the injected push error if the directive
	// were ignored; with it, the load completes without sending the pending
	// outbox batch.
	startLoadAgent(t, a)
	waitNodeStatus(t, hubPool, "store1", "active", 10*time.Second)
	waitNodeStatus(t, store1, "store1", "active", 10*time.Second)
	var override int
	if err := hubPool.QueryRow(ctx,
		`SELECT count(*) FROM hs_meta WHERE key = 'reload_skip_outbox_drain:store1'`).Scan(&override); err != nil {
		t.Fatalf("count override key: %v", err)
	}
	if override != 0 {
		t.Fatalf("skip-outbox-drain override rows after finish = %d, want 0", override)
	}
	hubShared := readTableMap(t, hubPool, "public.shared", []string{"id"})
	if len(hubShared) != 1 || !strings.Contains(hubShared["1"], `"hub"`) {
		t.Fatalf("hub shared rows after skip-drain load = %v, want only hub row", hubShared)
	}
	var pending int
	if err := store1.QueryRow(ctx, `SELECT count(*) FROM hs_txn WHERE commit_no IS NOT NULL`).Scan(&pending); err != nil {
		t.Fatalf("count local pending txns: %v", err)
	}
	if pending == 0 {
		t.Fatal("local pending outbox txns = 0 after skip-drain load, want batch left undrained")
	}
	localShared := readTableMap(t, store1, "public.shared", []string{"id"})
	if len(localShared) != 1 || !strings.Contains(localShared["1"], `"hub"`) {
		t.Fatalf("local shared rows after skip-drain load = %v, want hub snapshot", localShared)
	}

	// A normal reload after the finish clears any stale override.
	if err := admin.ReloadNodeWithOptions(ctx, hubPool, "store1", admin.ReloadOptions{SkipOutboxDrain: true}); err != nil {
		t.Fatalf("ReloadNodeWithOptions skip (stale): %v", err)
	}
	if err := admin.ReloadNode(ctx, hubPool, "store1"); err != nil {
		t.Fatalf("normal ReloadNode: %v", err)
	}
	if err := hubPool.QueryRow(ctx,
		`SELECT count(*) FROM hs_meta WHERE key = 'reload_skip_outbox_drain:store1'`).Scan(&override); err != nil {
		t.Fatalf("count override key after normal reload: %v", err)
	}
	if override != 0 {
		t.Fatalf("skip-outbox-drain override rows after normal reload = %d, want 0", override)
	}
}

// A table whose column names contain the legacy header delimiter or leading
// and trailing whitespace still loads: the hub sends the column list as JSON.
func TestTLOAD_LoadColumnNamesWithCommaAndSpaces(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, nil)
	spokePool := testutil.NewMigratedDB(t, "store1")
	const ddl = `CREATE TABLE public.weird_cols (
		id           int PRIMARY KEY,
		"a,b"        text NOT NULL,
		" padded "   text NOT NULL
	)`
	loadExec(t, hubPool, ddl)
	loadExec(t, spokePool, ddl)
	loadExec(t, hubPool, `INSERT INTO hs_channel (channel, priority, max_rows) VALUES ('catalog', 10, 20000)`)
	loadExec(t, hubPool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.weird_cols', 'catalog', 'row', ARRAY['id'])`)
	loadExec(t, hubPool, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr)
		VALUES ('public.weird_cols', 'hub', 'store', NULL)`)
	loadExec(t, hubPool, `INSERT INTO hs_meta (key, value) VALUES ('config_version', '1')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
	loadExec(t, hubPool, `INSERT INTO public.weird_cols (id, "a,b", " padded ")
		VALUES (1, 'left', 'right')`)
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	a := newLoadAgent(t, hubURL, spokePool, "store1", loadTestToken, nil)
	if err := a.Load(ctx); err != nil {
		t.Fatalf("Load with comma/space column names: %v", err)
	}
	rows := readTableMap(t, spokePool, "public.weird_cols", []string{"id"})
	if len(rows) != 1 {
		t.Fatalf("spoke weird_cols rows = %d, want 1: %v", len(rows), rows)
	}
	var row map[string]json.RawMessage
	if err := json.Unmarshal([]byte(rows["1"]), &row); err != nil {
		t.Fatalf("decode loaded row %q: %v", rows["1"], err)
	}
	var gotID int
	var comma, padded string
	if err := json.Unmarshal(row["id"], &gotID); err != nil {
		t.Fatalf("decode id: %v", err)
	}
	if err := json.Unmarshal(row["a,b"], &comma); err != nil {
		t.Fatalf("decode a,b: %v", err)
	}
	if err := json.Unmarshal(row[" padded "], &padded); err != nil {
		t.Fatalf("decode padded: %v", err)
	}
	if gotID != 1 || comma != "left" || padded != "right" {
		t.Fatalf("loaded row = id=%d a,b=%q padded=%q, want 1/left/right", gotID, comma, padded)
	}
}

// A table with DEL, non-ASCII (CJK/emoji), quote, backslash, comma and space
// column names loads through the real HTTP client: X-Columns-JSON is pure ASCII.
func TestTLOAD_LoadColumnNamesEscapedASCII(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, nil)
	spokePool := testutil.NewMigratedDB(t, "store1")
	ddl := "CREATE TABLE public.weird_unicode (\n" +
		"id int PRIMARY KEY,\n" +
		"\"a,b\" text NOT NULL,\n" +
		"\" padded \" text NOT NULL,\n" +
		"\"del\x7f\" text NOT NULL,\n" +
		"\"日本\" text NOT NULL,\n" +
		"\"emoji😀\" text NOT NULL,\n" +
		"\"q\"\"s\" text NOT NULL,\n" +
		"\"back\\slash\" text NOT NULL\n" +
		")"
	loadExec(t, hubPool, ddl)
	loadExec(t, spokePool, ddl)
	loadExec(t, hubPool, `INSERT INTO hs_channel (channel, priority, max_rows) VALUES ('catalog', 10, 20000)`)
	loadExec(t, hubPool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.weird_unicode', 'catalog', 'row', ARRAY['id'])`)
	loadExec(t, hubPool, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr)
		VALUES ('public.weird_unicode', 'hub', 'store', NULL)`)
	loadExec(t, hubPool, `INSERT INTO hs_meta (key, value) VALUES ('config_version', '1')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
	loadExec(t, hubPool,
		"INSERT INTO public.weird_unicode (id, \"a,b\", \" padded \", \"del\x7f\", \"日本\", \"emoji😀\", \"q\"\"s\", \"back\\slash\") "+
			"VALUES (1, $1, $2, $3, $4, $5, $6, $7)",
		"left", "right", "delval", "cjk", "emo", "quote", "slash")
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	a := newLoadAgent(t, hubURL, spokePool, "store1", loadTestToken, nil)
	if err := a.Load(ctx); err != nil {
		t.Fatalf("Load with escaped column names: %v", err)
	}
	var comma, padded, del, cjk, emoji, quote, backslash string
	if err := spokePool.QueryRow(ctx,
		"SELECT \"a,b\", \" padded \", \"del\x7f\", \"日本\", \"emoji😀\", \"q\"\"s\", \"back\\slash\" "+
			"FROM public.weird_unicode WHERE id = 1").Scan(&comma, &padded, &del, &cjk, &emoji, &quote, &backslash); err != nil {
		t.Fatalf("read loaded weird_unicode row: %v", err)
	}
	if comma != "left" || padded != "right" || del != "delval" || cjk != "cjk" ||
		emoji != "emo" || quote != "quote" || backslash != "slash" {
		t.Fatalf("loaded row = %q %q %q %q %q %q %q, want left/right/delval/cjk/emo/quote/slash",
			comma, padded, del, cjk, emoji, quote, backslash)
	}
}

// A writer committing around the load is serialized by the table lock: a
// commit before the lock is in the drained outbox and snapshot, and writes
// after the load commit stay local and reach the hub on the next push.
func TestTLOAD_LoadSerializesConcurrentWriter(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, nil)
	store1 := testutil.NewMigratedDB(t, "store1")
	createLoadSharedTable(t, hubPool, store1)
	registerLoadSharedConfig(t, hubPool)
	loadExec(t, hubPool, `INSERT INTO public.shared (id, v) VALUES (1, 'hub')`)
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	a := newLoadAgent(t, hubURL, store1, "store1", loadTestToken, nil)
	if err := a.SyncConfig(ctx); err != nil {
		t.Fatalf("SyncConfig: %v", err)
	}

	writerCtx, cancelWriter := context.WithCancel(ctx)
	var writerWG sync.WaitGroup
	var writtenMu sync.Mutex
	var written []int
	var writerErr atomic.Value
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for id := 1000; ; id++ {
			if writerCtx.Err() != nil {
				return
			}
			if _, err := store1.Exec(writerCtx,
				`INSERT INTO public.shared (id, v) VALUES ($1, 'live')`, id); err != nil {
				if writerCtx.Err() == nil {
					writerErr.Store(err)
				}
				return
			}
			writtenMu.Lock()
			written = append(written, id)
			writtenMu.Unlock()
			time.Sleep(2 * time.Millisecond)
		}
	}()
	waitForCondition(t, 5*time.Second, "live writer to start", func() bool {
		writtenMu.Lock()
		defer writtenMu.Unlock()
		return len(written) >= 2
	})

	if err := a.Load(ctx); err != nil {
		cancelWriter()
		writerWG.Wait()
		t.Fatalf("Load: %v", err)
	}
	cancelWriter()
	writerWG.Wait()
	if err := writerErr.Load(); err != nil {
		t.Fatalf("writer failed: %v", err)
	}
	if _, err := a.PushChannel(ctx, "catalog"); err != nil {
		t.Fatalf("post-load PushChannel: %v", err)
	}
	writtenMu.Lock()
	ids := append([]int(nil), written...)
	writtenMu.Unlock()
	spokeRows := readTableMap(t, store1, "public.shared", []string{"id"})
	hubRows := readTableMap(t, hubPool, "public.shared", []string{"id"})
	for _, id := range ids {
		key := strconv.Itoa(id)
		if _, ok := spokeRows[key]; !ok {
			t.Fatalf("spoke lost concurrent row %d", id)
		}
		if _, ok := hubRows[key]; !ok {
			t.Fatalf("hub missing concurrent row %d", id)
		}
	}
	if !maps.Equal(spokeRows, hubRows) {
		t.Fatalf("spoke and hub diverged after concurrent writer: spoke=%d hub=%d", len(spokeRows), len(hubRows))
	}
}

// The hub's per-table COPY query embeds column names and route-filter literals
// as SQL string literals. A hub connection whose role/database defaults
// standard_conforming_strings to off must still parse backslash identifiers
// and filter values literally.
func TestTLOAD_HubCopyPinsStandardConformingStrings(t *testing.T) {
	ctx := context.Background()
	base := testutil.NewMigratedDB(t, "hub")
	cfg, err := pgxpool.ParseConfig(testutil.DSN(t, base))
	if err != nil {
		t.Fatalf("parse hub DSN: %v", err)
	}
	cfg.ConnConfig.RuntimeParams["standard_conforming_strings"] = "off"
	hubPool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("open off hub pool: %v", err)
	}
	t.Cleanup(hubPool.Close)
	var setting string
	if err := hubPool.QueryRow(ctx, `SHOW standard_conforming_strings`).Scan(&setting); err != nil {
		t.Fatalf("show standard_conforming_strings: %v", err)
	}
	if setting != "off" {
		t.Fatalf("hub session standard_conforming_strings = %q, want off", setting)
	}

	_, hubURL := startLoadHubOnPool(t, hubPool, nil)
	spokePool := testutil.NewMigratedDB(t, "store1")
	const ddl = `CREATE TABLE public."bs\tbl" ("id\key" int PRIMARY KEY, "v\col" text NOT NULL)`
	const table = `public.bs\tbl`
	const keyCol = `id\key`
	const valCol = `v\col`
	loadExec(t, hubPool, ddl)
	loadExec(t, spokePool, ddl)
	loadExec(t, hubPool, `INSERT INTO hs_channel (channel, priority, max_rows) VALUES ('catalog', 10, 20000)`)
	loadExec(t, hubPool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ($1, 'catalog', 'row', ARRAY[$2])`, table, keyCol)
	loadExec(t, hubPool, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr)
		VALUES ($1, 'hub', 'store', $2)`, table, `o.row_data->>'v\col' = 'v\al'`)
	loadExec(t, hubPool, `INSERT INTO hs_meta (key, value) VALUES ('config_version', '1')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
	loadExec(t, hubPool, `INSERT INTO "public"."bs\tbl" ("id\key", "v\col") VALUES (1, $1)`, `v\al`)
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}

	a := newLoadAgent(t, hubURL, spokePool, "store1", loadTestToken, nil)
	if err := a.Load(ctx); err != nil {
		t.Fatalf("Load with standard_conforming_strings=off hub session: %v", err)
	}
	var js string
	q := "SELECT to_jsonb(t)::text FROM " + pgx.Identifier{"public", `bs\tbl`}.Sanitize() + " t"
	if err := spokePool.QueryRow(ctx, q).Scan(&js); err != nil {
		t.Fatalf("read loaded row: %v", err)
	}
	var row map[string]json.RawMessage
	if err := json.Unmarshal([]byte(js), &row); err != nil {
		t.Fatalf("decode loaded row %q: %v", js, err)
	}
	var gotKey int
	if err := json.Unmarshal(row[keyCol], &gotKey); err != nil || gotKey != 1 {
		t.Fatalf("loaded %q = %s (%v), want 1", keyCol, row[keyCol], err)
	}
	var colVal string
	if err := json.Unmarshal(row[valCol], &colVal); err != nil {
		t.Fatalf("decode %q: %v", valCol, err)
	}
	if colVal != `v\al` {
		t.Fatalf("loaded %q = %q, want backslash literal", valCol, colVal)
	}
}
