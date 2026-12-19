//go:build integration

package agent_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/outbox"
)

func TestAgentPush_RoutedTxnCountExcludesFilteredTxns(t *testing.T) {
	pool, ctx := setupCapturedTable(t, "store1", "trading", "t_routed")
	iExec(t, ctx, pool, `CREATE TABLE public.t_unrouted (id int PRIMARY KEY, v text)`)
	iExec(t, ctx, pool, `CREATE TRIGGER hs_cap_t_unrouted AFTER INSERT OR UPDATE OR DELETE ON public.t_unrouted
		FOR EACH ROW EXECUTE FUNCTION hs_capture_row('trading', 'id')`)
	iExec(t, ctx, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active') ON CONFLICT DO NOTHING`)
	iExec(t, ctx, pool, `INSERT INTO hs_channel (channel) VALUES ('trading') ON CONFLICT DO NOTHING`)
	for _, tb := range []string{"t_routed", "t_unrouted"} {
		iExec(t, ctx, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
			VALUES ('public.'||$1, 'trading', 'row', ARRAY['id'])`, tb)
	}
	iExec(t, ctx, pool, `INSERT INTO hs_route (table_name, from_group, to_group) VALUES ('public.t_routed', 'store', 'hub')`)
	iExec(t, ctx, pool, `INSERT INTO hs_route (table_name, from_group, to_group) VALUES ('public.t_unrouted', 'hub', 'store')`)
	iExec(t, ctx, pool, `INSERT INTO hs_meta (key, value) VALUES ('config_version', '1')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)

	// Txn 1: routed, Txn 2: unrouted only (0 routed rows), Txn 3: routed.
	insertRowsInTxn(t, ctx, pool, "t_routed", 1)
	insertRowsInTxn(t, ctx, pool, "t_unrouted", 2)
	insertRowsInTxn(t, ctx, pool, "t_routed", 3)

	hub := newIHub(t, func(n int, rec iHubRecord, w http.ResponseWriter) {
		w.WriteHeader(http.StatusOK)
	})
	a := newIntegrationAgent(t, hub.URL(), pool, nil, 0)
	sent, err := a.PushChannel(ctx, "trading")
	if err != nil {
		t.Fatalf("PushChannel: %v", err)
	}
	if sent != 1 {
		t.Fatalf("sent = %d, want 1", sent)
	}
	reqs := hub.reqs()
	if len(reqs) != 1 {
		t.Fatalf("hub requests = %d, want 1", len(reqs))
	}
	rec := reqs[0]
	if rec.DecodeErr != nil {
		t.Fatalf("decode: %v", rec.DecodeErr)
	}
	if rec.Hdr.RowCount != 2 || len(rec.Rows) != 2 {
		t.Fatalf("header row_count=%d rows=%d, want 2", rec.Hdr.RowCount, len(rec.Rows))
	}
	if rec.Hdr.TxnCount != 2 {
		t.Fatalf("header txn_count=%d, want 2 post-routing transactions (excluded unrouted-only txn)", rec.Hdr.TxnCount)
	}
}

func TestAgentPush_ConcurrentRouteMutationNoMismatch(t *testing.T) {
	pool, ctx := setupCapturedTable(t, "store1", "trading", "t_routed")
	iExec(t, ctx, pool, `CREATE TABLE public.t_unrouted (id int PRIMARY KEY, v text)`)
	iExec(t, ctx, pool, `CREATE TRIGGER hs_cap_t_unrouted AFTER INSERT OR UPDATE OR DELETE ON public.t_unrouted
		FOR EACH ROW EXECUTE FUNCTION hs_capture_row('trading', 'id')`)

	// 2 txns on t_routed, 1 txn on t_unrouted.
	insertRowsInTxn(t, ctx, pool, "t_routed", 1)
	insertRowsInTxn(t, ctx, pool, "t_routed", 2)
	insertRowsInTxn(t, ctx, pool, "t_unrouted", 10)

	var routingCalls atomic.Int64
	cutter := outbox.New(outbox.Options{
		Pool: pool,
		Routing: func(peer, channel string) (string, []any, error) {
			if routingCalls.Add(1) == 1 {
				return "AND o.table_name = 'public.t_routed'", nil, nil
			}
			// Simulate a concurrent route flip between count and stream.
			return "AND o.table_name = 'public.t_unrouted'", nil, nil
		},
	})

	hub := newIHub(t, func(n int, rec iHubRecord, w http.ResponseWriter) {
		w.WriteHeader(http.StatusOK)
	})
	a := newIntegrationAgent(t, hub.URL(), pool, cutter, 0)
	sent, err := a.PushChannel(ctx, "trading")
	if err != nil {
		t.Fatalf("PushChannel failed (likely count/stream predicate mismatch): %v", err)
	}
	if sent != 1 {
		t.Fatalf("sent = %d, want 1", sent)
	}
	reqs := hub.reqs()
	if len(reqs) != 1 {
		t.Fatalf("hub requests = %d, want 1", len(reqs))
	}
	if reqs[0].DecodeErr != nil {
		t.Fatalf("decode: %v", reqs[0].DecodeErr)
	}
	if reqs[0].Hdr.RowCount != 2 || reqs[0].Hdr.TxnCount != 2 || len(reqs[0].Rows) != 2 {
		t.Fatalf("hdr row=%d txn=%d rows=%d, want 2/2/2",
			reqs[0].Hdr.RowCount, reqs[0].Hdr.TxnCount, len(reqs[0].Rows))
	}
	if got := routingCalls.Load(); got != 1 {
		t.Fatalf("routing predicate called %d times, want 1", got)
	}
}

func TestAgentPush_EmptyRoutedBatchNoMarkSent(t *testing.T) {
	pool, ctx := setupCapturedTable(t, "store1", "trading", "t_routed")
	iExec(t, ctx, pool, `CREATE TABLE public.t_unrouted (id int PRIMARY KEY, v text)`)
	iExec(t, ctx, pool, `CREATE TRIGGER hs_cap_t_unrouted AFTER INSERT OR UPDATE OR DELETE ON public.t_unrouted
		FOR EACH ROW EXECUTE FUNCTION hs_capture_row('trading', 'id')`)
	iExec(t, ctx, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active') ON CONFLICT DO NOTHING`)
	iExec(t, ctx, pool, `INSERT INTO hs_channel (channel) VALUES ('trading') ON CONFLICT DO NOTHING`)
	for _, tb := range []string{"t_routed", "t_unrouted"} {
		iExec(t, ctx, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
			VALUES ('public.'||$1, 'trading', 'row', ARRAY['id'])`, tb)
	}
	iExec(t, ctx, pool, `INSERT INTO hs_route (table_name, from_group, to_group) VALUES ('public.t_routed', 'store', 'hub')`)
	iExec(t, ctx, pool, `INSERT INTO hs_route (table_name, from_group, to_group) VALUES ('public.t_unrouted', 'hub', 'store')`)
	iExec(t, ctx, pool, `INSERT INTO hs_meta (key, value) VALUES ('config_version', '1')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)

	iExec(t, ctx, pool, `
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

	insertRowsInTxn(t, ctx, pool, "t_unrouted", 1, 2)

	hub := newIHub(t, func(n int, rec iHubRecord, w http.ResponseWriter) {
		t.Errorf("hub received POST for empty routed batch")
		w.WriteHeader(http.StatusOK)
	})
	a := newIntegrationAgent(t, hub.URL(), pool, nil, 0)
	sent, err := a.PushChannel(ctx, "trading")
	if err != nil {
		t.Fatalf("PushChannel: %v", err)
	}
	if sent != 0 {
		t.Fatalf("sent = %d, want 0", sent)
	}
	if got := len(hub.reqs()); got != 0 {
		t.Fatalf("hub requests = %d, want 0", got)
	}
	if got := iQueryInt(t, ctx, pool, `SELECT count(*) FROM hs_batch WHERE peer='hub' AND channel='trading' AND status='acked'`); got != 1 {
		t.Fatalf("acked empty batch count = %d, want 1", got)
	}
}

func TestAgentPush_ClosesReadTxWhileHubPausesBefore200(t *testing.T) {
	pool, ctx := setupCapturedTable(t, "store1", "trading", "t_ord")
	insertRowsInTxn(t, ctx, pool, "t_ord", 1, 2, 3)

	bodyReceived := make(chan struct{}, 1)
	releaseResp := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if err != nil {
			t.Errorf("hub read body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		bodyReceived <- struct{}{}
		<-releaseResp
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	a := newIntegrationAgent(t, srv.URL, pool, nil, 0)
	pushDone := make(chan error, 1)
	var sent atomic.Int64
	go func() {
		n, err := a.PushChannel(ctx, "trading")
		sent.Store(int64(n))
		pushDone <- err
	}()

	select {
	case <-bodyReceived:
	case <-time.After(5 * time.Second):
		close(releaseResp)
		t.Fatal("hub did not receive push body within 5s")
	}

	// While hub is still paused before replying 200 OK, the spoke's
	// REPEATABLE READ tx must already be closed (0 idle in transaction).
	deadline := time.Now().Add(2 * time.Second)
	for {
		var idleInTx int
		if err := pool.QueryRow(ctx,
			`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state = 'idle in transaction'`).
			Scan(&idleInTx); err != nil {
			close(releaseResp)
			t.Fatalf("query pg_stat_activity: %v", err)
		}
		if idleInTx == 0 {
			break
		}
		if time.Now().After(deadline) {
			close(releaseResp)
			t.Fatalf("spoke has %d idle in transaction session(s) while hub paused before 200 OK", idleInTx)
		}
		time.Sleep(10 * time.Millisecond)
	}

	close(releaseResp)
	if err := <-pushDone; err != nil {
		t.Fatalf("PushChannel: %v", err)
	}
	if got := sent.Load(); got != 1 {
		t.Fatalf("sent = %d, want 1", got)
	}
}

func TestAgentPush_MaxConnsOneDoesNotDeadlock(t *testing.T) {
	basePool, baseCtx := setupCapturedTable(t, "store1", "trading", "t_ord")
	insertRowsInTxn(t, baseCtx, basePool, "t_ord", 1)

	ctx, cancel := context.WithTimeout(baseCtx, 10*time.Second)
	defer cancel()
	cfg := basePool.Config().Copy()
	cfg.MaxConns = 1
	cfg.MinConns = 0
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("pgxpool.NewWithConfig: %v", err)
	}
	t.Cleanup(pool.Close)

	hub := newIHub(t, func(n int, rec iHubRecord, w http.ResponseWriter) {
		w.WriteHeader(http.StatusOK)
	})
	a := newIntegrationAgent(t, hub.URL(), pool, nil, 0)
	sent, err := a.PushChannel(ctx, "trading")
	if err != nil {
		t.Fatalf("PushChannel on MaxConns=1: %v", err)
	}
	if sent != 1 {
		t.Fatalf("sent = %d, want 1", sent)
	}
	if got := iQueryInt(t, ctx, pool, `SELECT count(*) FROM hs_batch WHERE peer='hub' AND channel='trading' AND status='acked'`); got != 1 {
		t.Fatalf("acked batch count = %d, want 1", got)
	}
}
