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
}

func insertLocalAgentNode(t *testing.T, pool *pgxpool.Pool, nodeID string) {
	t.Helper()
	loadExec(t, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES ($1, 'store', 'needs_load')
		ON CONFLICT (node_id) DO NOTHING`, nodeID)
}

func startLoadHub(t *testing.T, mutate func(*hub.Options)) (*hub.Server, *pgxpool.Pool, string) {
	t.Helper()
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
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
	return srv, pool, "http://" + pub.Addr().String()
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

	a := newLoadAgent(t, hubURL, spokePool, "store1", loadTestToken, nil)
	startLoadAgent(t, a)
	waitNodeStatus(t, hubPool, "store1", "active", 90*time.Second)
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

// A snapshot load discards the position remembered for the hub's earlier
// batches, so batches of the rebuilt cursor are not refused as a re-cut range.
func TestTLOAD_LoadClearsHubPosition(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, nil)
	spokePool := testutil.NewMigratedDB(t, "store1")
	setupLoadSchema(t, hubPool)
	setupLoadSchema(t, spokePool)
	registerLoadConfig(t, hubPool)
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	loadExec(t, spokePool, `INSERT INTO hs_peer_position (peer, channel, epoch, applied_to_no, last_batch_id)
		VALUES ('hub', 'catalog', 5, 500, gen_random_uuid())`)
	a := newLoadAgent(t, hubURL, spokePool, "store1", loadTestToken, nil)
	if err := a.Load(ctx); err != nil {
		t.Fatalf("Load: %v", err)
	}
	var n int
	if err := spokePool.QueryRow(ctx, `SELECT count(*) FROM hs_peer_position WHERE peer = 'hub'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("hub positions after load = %d, want 0", n)
	}
}

// A spoke whose batch to the hub was refused (and given up on) before a reload
// must be able to push again once the load has cleared the hub's record of it:
// the load resets the failed batch instead of leaving the channel blocked until
// an operator runs `batch retry`.
func TestTLOAD_ReloadUnblocksFailedBatchToHub(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, nil)
	spokePool := testutil.NewMigratedDB(t, "store1")
	setupLoadSchema(t, hubPool)
	setupLoadSchema(t, spokePool)
	registerLoadConfig(t, hubPool)
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	loadExec(t, spokePool, `INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts, last_error, epoch)
		VALUES (gen_random_uuid(), 'hub', 'orders', 0, 5, 1, 1, 'failed', 9, 'bad_batch: position', 1)`)
	loadExec(t, spokePool, `INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts, epoch)
		VALUES (gen_random_uuid(), 'other', 'orders', 0, 5, 1, 1, 'failed', 9, 1)`)

	a := newLoadAgent(t, hubURL, spokePool, "store1", loadTestToken, nil)
	if err := a.Load(ctx); err != nil {
		t.Fatalf("Load: %v", err)
	}
	var status string
	var attempts int
	var lastErr *string
	if err := spokePool.QueryRow(ctx, `SELECT status, attempts, last_error FROM hs_batch WHERE peer = 'hub'`).Scan(&status, &attempts, &lastErr); err != nil {
		t.Fatalf("read batch: %v", err)
	}
	if status != "ready" || attempts != 0 || lastErr != nil {
		t.Fatalf("batch to hub = %s attempts=%d last_error=%v, want ready 0 nil", status, attempts, lastErr)
	}
	var other string
	if err := spokePool.QueryRow(ctx, `SELECT status FROM hs_batch WHERE peer = 'other'`).Scan(&other); err != nil || other != "failed" {
		t.Fatalf("batch to another peer = %q (%v), want untouched failed", other, err)
	}
}
