//go:build integration

package hub_test

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/hub"
	"hubsync/internal/outbox"
	"hubsync/internal/route"
	"hubsync/internal/testutil"
)

func TestPull_RoutedTxnCountExcludesFilteredTxns(t *testing.T) {
	env := newPullITEnv(t)
	ctx := context.Background()

	// Txn 1: routed to store1 (public.product).
	if _, err := env.hub.Pool.Exec(ctx,
		`INSERT INTO public.product (id, name) VALUES (1, 'p1')`); err != nil {
		t.Fatalf("insert product: %v", err)
	}
	// Txn 2: filtered out for store1 (0 routed rows).
	if _, err := env.hub.Pool.Exec(ctx,
		`INSERT INTO public.price (id, store_id, amount) VALUES (20, 'store2', 200)`); err != nil {
		t.Fatalf("insert store2 price: %v", err)
	}
	// Txn 3: routed to store1 (public.price for store1).
	if _, err := env.hub.Pool.Exec(ctx,
		`INSERT INTO public.price (id, store_id, amount) VALUES (21, 'store1', 100)`); err != nil {
		t.Fatalf("insert store1 price: %v", err)
	}

	pullURL := env.hub.URL + "/v1/pull?channel=catalog"
	resp := pullITDo(t, http.MethodGet, pullURL, pullITNode1, pullITToken1, "zstd", nil)
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		t.Fatalf("pull status = %d, want 200: %s", resp.StatusCode, body)
	}
	hdr, rows := pullITDecode(t, resp)
	if hdr.RowCount != 2 || len(rows) != 2 {
		t.Fatalf("header row_count=%d rows=%d, want 2", hdr.RowCount, len(rows))
	}
	if hdr.TxnCount != 2 {
		t.Fatalf("header txn_count=%d, want 2 post-routing transactions (excluded store2-only txn)", hdr.TxnCount)
	}
}

func TestPull_ConcurrentRouteMutationNoMismatch(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	router := route.NewRouter(pool)

	var routingCalls atomic.Int64
	cutter := outbox.New(outbox.Options{
		Pool: pool,
		Routing: func(peer, channel string) (string, []any, error) {
			call := routingCalls.Add(1)
			pred, args, err := router.Predicate(peer, channel)
			if err != nil {
				return "", nil, err
			}
			// Simulate a concurrent hs_route update + Router.Refresh landing
			// between CountRows and Stream when they do not share one routing
			// predicate evaluation and REPEATABLE READ snapshot.
			if call == 1 {
				if _, err := pool.Exec(ctx, `UPDATE hs_route SET enabled = false WHERE table_name = 'public.price'`); err != nil {
					return "", nil, err
				}
				if _, err := pool.Exec(ctx, `UPDATE hs_meta SET value = '2' WHERE key = 'config_version'`); err != nil {
					return "", nil, err
				}
				if err := router.Refresh(ctx); err != nil {
					return "", nil, err
				}
			}
			return pred, args, nil
		},
	})

	h := testutil.StartHub(t,
		testutil.WithHubPool(pool),
		testutil.WithHubOptions(func(o *hub.Options) {
			o.Router = router
			o.Outbox = cutter
		}),
	)
	if err := admin.RegisterNodeWithToken(ctx, pool, pullITNode1, "store", pullITToken1); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	pushExec(t, h, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, pullITNode1)
	pushExec(t, h, `INSERT INTO hs_meta (key, value) VALUES ('schema_version', '7'), ('config_version', '1')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
	pushExec(t, h, `INSERT INTO hs_channel (channel, priority) VALUES ('catalog', 10)`)
	pushExec(t, h, `CREATE TABLE public.product (id int PRIMARY KEY, name text NOT NULL)`)
	pushExec(t, h, `CREATE TABLE public.price (id int PRIMARY KEY, store_id text NOT NULL, amount int NOT NULL)`)
	pushExec(t, h, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES
		('public.product', 'catalog', 'row', ARRAY['id']),
		('public.price', 'catalog', 'row', ARRAY['id'])`)
	pushExec(t, h, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr) VALUES
		('public.product', 'hub', 'store', NULL),
		('public.price', 'hub', 'store', 'o.row_data->>''store_id'' = :target')`)
	installer := admin.NewCaptureInstaller(pool)
	if err := installer.Install(ctx, "public.product"); err != nil {
		t.Fatalf("install product capture: %v", err)
	}
	if err := installer.Install(ctx, "public.price"); err != nil {
		t.Fatalf("install price capture: %v", err)
	}

	// Txn 1: product, Txn 2: price for store1.
	pushExec(t, h, `INSERT INTO public.product (id, name) VALUES (1, 'p1')`)
	pushExec(t, h, `INSERT INTO public.price (id, store_id, amount) VALUES (10, 'store1', 100)`)

	pullURL := h.URL + "/v1/pull?channel=catalog"
	resp := pullITDo(t, http.MethodGet, pullURL, pullITNode1, pullITToken1, "identity", nil)
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		t.Fatalf("pull status = %d, want 200: %s", resp.StatusCode, body)
	}
	hdr, rows := pullITDecode(t, resp)
	if hdr.RowCount != 2 || len(rows) != 2 || hdr.TxnCount != 2 {
		t.Fatalf("header row_count=%d txn_count=%d rows=%d, want 2/2/2", hdr.RowCount, hdr.TxnCount, len(rows))
	}
	if got := routingCalls.Load(); got != 1 {
		t.Fatalf("routing predicate called %d times, want 1", got)
	}
}

func TestPull_EmptyRoutedBatchNoMarkSent(t *testing.T) {
	env := newPullITEnv(t)
	ctx := context.Background()

	// Fail loudly if anything transitions an empty routed batch to status='sent'.
	pushExec(t, env.hub, `
		CREATE FUNCTION hs_test_forbid_sent() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.status = 'sent' THEN
				RAISE EXCEPTION 'unexpected MarkSent on empty routed batch %', NEW.batch_id;
			END IF;
			RETURN NEW;
		END;
		$$;
		CREATE TRIGGER hs_test_forbid_sent_trg
			BEFORE INSERT OR UPDATE ON hs_batch
			FOR EACH ROW EXECUTE FUNCTION hs_test_forbid_sent();
	`)

	if _, err := env.hub.Pool.Exec(ctx,
		`INSERT INTO public.price (id, store_id, amount) VALUES (11, 'store2', 200)`); err != nil {
		t.Fatalf("insert store2 price: %v", err)
	}

	resp := pullITDo(t, http.MethodGet, env.hub.URL+"/v1/pull?channel=catalog", pullITNode1, pullITToken1, "zstd", nil)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("store1 pull status = %d, want 204", resp.StatusCode)
	}
	if got := pushCount(t, env.hub,
		`SELECT count(*) FROM hs_batch WHERE peer = $1 AND channel = 'catalog' AND status = 'acked'`, pullITNode1); got != 1 {
		t.Fatalf("acked empty batch count = %d, want 1", got)
	}
}

func TestPull_PostHeaderAbortRollsBackCleanly(t *testing.T) {
	env := newPullITEnv(t)
	ctx := context.Background()

	pad := strings.Repeat("x", 2048)
	if _, err := env.hub.Pool.Exec(ctx,
		`INSERT INTO public.product (id, name) SELECT g, $1 || g FROM generate_series(1, 200) g`, pad); err != nil {
		t.Fatalf("insert products: %v", err)
	}

	req, err := http.NewRequest(http.MethodGet, env.hub.URL+"/v1/pull?channel=catalog", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+pullITToken1)
	req.Header.Set("X-Node-Id", pullITNode1)
	req.Header.Set("Accept-Encoding", "identity")
	client := &http.Client{
		Timeout:   15 * time.Second,
		Transport: &http.Transport{DisableCompression: true},
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET pull: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		t.Fatalf("pull status = %d, want 200: %s", resp.StatusCode, body)
	}
	// Read only a small prefix (header) and abort the connection mid-stream.
	buf := make([]byte, 64)
	if _, err := io.ReadFull(resp.Body, buf); err != nil {
		_ = resp.Body.Close()
		t.Fatalf("read header prefix: %v", err)
	}
	_ = resp.Body.Close()

	// Wait briefly for server goroutine to observe broken pipe, panic
	// ErrAbortHandler, and roll back the REPEATABLE READ transaction.
	deadline := time.Now().Add(3 * time.Second)
	for {
		var idleInTx int
		if err := env.hub.Pool.QueryRow(ctx,
			`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state = 'idle in transaction'`).
			Scan(&idleInTx); err != nil {
			t.Fatalf("query pg_stat_activity: %v", err)
		}
		acquired := env.hub.Pool.Stat().AcquiredConns()
		if idleInTx == 0 && acquired == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after pull abort: idle_in_tx=%d acquired_conns=%d, want 0/0", idleInTx, acquired)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestPull_MaxConnsOneDoesNotDeadlock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	basePool := testutil.NewMigratedDB(t, "hub")
	cfg := basePool.Config().Copy()
	cfg.MaxConns = 1
	cfg.MinConns = 0
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("pgxpool.NewWithConfig: %v", err)
	}
	t.Cleanup(pool.Close)

	h := testutil.StartHub(t, testutil.WithHubPool(pool))
	if err := admin.RegisterNodeWithToken(ctx, pool, pullITNode1, "store", pullITToken1); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	pushExec(t, h, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, pullITNode1)
	pushExec(t, h, `INSERT INTO hs_meta (key, value) VALUES ('schema_version', '7')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
	pushExec(t, h, `INSERT INTO hs_channel (channel, priority) VALUES ('catalog', 10)`)
	pushExec(t, h, `CREATE TABLE public.product (id int PRIMARY KEY, name text NOT NULL)`)
	pushExec(t, h, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.product', 'catalog', 'row', ARRAY['id'])`)
	pushExec(t, h, `INSERT INTO hs_route (table_name, from_group, to_group)
		VALUES ('public.product', 'hub', 'store')`)
	if err := admin.NewCaptureInstaller(pool).Install(ctx, "public.product"); err != nil {
		t.Fatalf("install product capture: %v", err)
	}
	pushExec(t, h, `INSERT INTO public.product (id, name) VALUES (1, 'p1')`)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.URL+"/v1/pull?channel=catalog", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+pullITToken1)
	req.Header.Set("X-Node-Id", pullITNode1)
	req.Header.Set("Accept-Encoding", "zstd")
	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{DisableCompression: true}}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("pull on MaxConns=1: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		t.Fatalf("pull status = %d, want 200: %s", resp.StatusCode, body)
	}
	hdr, rows := pullITDecode(t, resp)
	if hdr.RowCount != 1 || hdr.TxnCount != 1 || len(rows) != 1 {
		t.Fatalf("header row_count=%d txn_count=%d rows=%d, want 1/1/1", hdr.RowCount, hdr.TxnCount, len(rows))
	}
	if got := pushCount(t, h, `SELECT count(*) FROM hs_batch WHERE batch_id = $1 AND status = 'sent'`, hdr.BatchID); got != 1 {
		t.Fatalf("batch status='sent' count = %d, want 1", got)
	}
}
