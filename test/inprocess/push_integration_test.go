//go:build integration

package inprocess_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

// M1 end-to-end: a captured write on a spoke reaches the hub through the real
// agent push loop, the real HTTP handler and the real applier, byte for byte.

const salesDDL = `CREATE TABLE public.sale (
	site_id int NOT NULL,
	sale_id bigint NOT NULL,
	total   numeric(20,6) NOT NULL,
	note    text,
	PRIMARY KEY (site_id, sale_id)
)`

func mustExec(t *testing.T, p *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := p.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

// registerSale registers channel "trading" and public.sale (capture mode) in
// the control tables of a node's database and creates the application table.
func registerSale(t *testing.T, p *pgxpool.Pool, mode string) {
	t.Helper()
	mustExec(t, p, salesDDL)
	mustExec(t, p, `INSERT INTO hs_channel (channel, priority) VALUES ('trading', 20) ON CONFLICT DO NOTHING`)
	mustExec(t, p, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.sale', 'trading', $1, ARRAY['site_id','sale_id'])`, mode)
	// The hub applies only tables routed from the pushing group to hub (D-037.1).
	mustExec(t, p, `INSERT INTO hs_route (table_name, from_group, to_group) VALUES ('public.sale', 'store', 'hub')`)
}

func tableDigest(t *testing.T, p *pgxpool.Pool) (int64, string) {
	t.Helper()
	var n int64
	var sum string
	err := p.QueryRow(context.Background(), `
		SELECT count(*), coalesce(md5(string_agg(to_jsonb(s)::text, '|' ORDER BY site_id, sale_id)), '')
		FROM public.sale s`).Scan(&n, &sum)
	if err != nil {
		t.Fatalf("digest: %v", err)
	}
	return n, sum
}

func waitDigestEqual(t *testing.T, spoke, hub *pgxpool.Pool, wantRows int64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		sn, ss := tableDigest(t, spoke)
		hn, hs := tableDigest(t, hub)
		if sn == wantRows && hn == wantRows && ss == hs {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("not converged after %s: spoke rows=%d md5=%s, hub rows=%d md5=%s, want rows=%d",
				timeout, sn, ss, hn, hs, wantRows)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func startPair(t *testing.T, mode string) (*testutil.Hub, *testutil.Agent) {
	t.Helper()
	h := testutil.StartHub(t)
	as := testutil.StartAgents(t, h, 1)
	a := as[0]
	registerSale(t, h.Pool, mode)
	registerSale(t, a.Pool, mode)
	if err := admin.NewCaptureInstaller(a.Pool).Install(context.Background(), "public.sale"); err != nil {
		t.Fatalf("capture install: %v", err)
	}
	// An initial load would activate the node; the harness registers it as
	// needs_load. These tests do not run a load, so mark it active directly.
	mustExec(t, h.Pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, a.NodeID)
	testutil.WaitHello(t, 10*time.Second, a)
	return h, a
}

func TestM1E2E_CapturedWriteReachesHub(t *testing.T) {
	for _, mode := range []string{"row", "statement"} {
		t.Run(mode, func(t *testing.T) {
			h, a := startPair(t, mode)
			ctx := context.Background()

			mustExec(t, a.Pool, `INSERT INTO public.sale VALUES
				(1, 9007199254740993, 125000.000001, 'big id and exact numeric'),
				(1, 2, 0.1, NULL)`)
			waitDigestEqual(t, a.Pool, h.Pool, 2, 20*time.Second)

			// update and delete travel too
			mustExec(t, a.Pool, `UPDATE public.sale SET total = 7.5, note = 'u' WHERE sale_id = 2`)
			mustExec(t, a.Pool, `DELETE FROM public.sale WHERE sale_id = 9007199254740993`)
			waitDigestEqual(t, a.Pool, h.Pool, 1, 20*time.Second)

			var total string
			if err := h.Pool.QueryRow(ctx, `SELECT total::text FROM public.sale WHERE sale_id = 2`).Scan(&total); err != nil {
				t.Fatal(err)
			}
			if total != "7.500000" {
				t.Fatalf("hub total = %q, want 7.500000", total)
			}

			// the spoke's cursor advanced and the hub recorded the batches
			// The hub converges before the agent has recorded the ack locally, so
			// poll for the cursor instead of reading it once.
			var acked int64
			for deadline := time.Now().Add(10 * time.Second); ; {
				if err := a.Pool.QueryRow(ctx,
					`SELECT coalesce(max(acked_no),0) FROM hs_cursor WHERE peer='hub' AND channel='trading'`).Scan(&acked); err != nil {
					t.Fatal(err)
				}
				if acked >= 3 || time.Now().After(deadline) {
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
			if acked < 3 {
				t.Fatalf("spoke acked_no = %d, want >= 3 (three commits)", acked)
			}
			var applied int
			if err := h.Pool.QueryRow(ctx, `SELECT count(*) FROM hs_applied_batch WHERE peer = $1`, a.NodeID).Scan(&applied); err != nil {
				t.Fatal(err)
			}
			if applied < 1 {
				t.Fatalf("hub hs_applied_batch rows for %s = %d, want >= 1", a.NodeID, applied)
			}

			// the hub did not re-capture what it applied (no triggers on the hub
			// table, and the applying guard is on): its outbox stays empty
			var hubOutbox int
			if err := h.Pool.QueryRow(ctx, `SELECT count(*) FROM hs_outbox`).Scan(&hubOutbox); err != nil {
				t.Fatal(err)
			}
			if hubOutbox != 0 {
				t.Fatalf("hub hs_outbox rows = %d, want 0", hubOutbox)
			}
		})
	}
}

func TestM1E2E_ConcurrentWritersConverge(t *testing.T) {
	h, a := startPair(t, "row")
	const writers, perWriter = 4, 50

	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				id := w*1000 + i
				// insert, then update the same key in a later transaction: order
				// within a key must survive batching
				if _, err := a.Pool.Exec(context.Background(),
					`INSERT INTO public.sale VALUES ($1, $2, $3, 'v1')`, w, id, fmt.Sprintf("%d.250000", i)); err != nil {
					t.Errorf("insert: %v", err)
					return
				}
				if _, err := a.Pool.Exec(context.Background(),
					`UPDATE public.sale SET note = 'v2', total = total + 1 WHERE site_id = $1 AND sale_id = $2`, w, id); err != nil {
					t.Errorf("update: %v", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	waitDigestEqual(t, a.Pool, h.Pool, writers*perWriter, 60*time.Second)

	var v2 int
	if err := h.Pool.QueryRow(context.Background(), `SELECT count(*) FROM public.sale WHERE note = 'v2'`).Scan(&v2); err != nil {
		t.Fatal(err)
	}
	if v2 != writers*perWriter {
		t.Fatalf("hub rows with the final value = %d, want %d (an update was applied before its insert)", v2, writers*perWriter)
	}
}

type heldLoad struct {
	nodeID string
	token  string
	loadID string
}

// holdLoadSlot registers a fake node and starts a hub load for it, consuming
// one of the hub's max_concurrent_loads slots until finishLoad. The fake node
// has no hub-to-store tables, so the held load is just an open snapshot.
func holdLoadSlot(t *testing.T, h *testutil.Hub, nodeID string) heldLoad {
	t.Helper()
	token, err := admin.RegisterNode(context.Background(), h.Pool, nodeID, "store", rand.Reader)
	if err != nil {
		t.Fatalf("register blocker %s: %v", nodeID, err)
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, h.URL+"/v1/load/begin", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Node-Id", nodeID)
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("blocker %s load begin: %v", nodeID, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("blocker %s load begin status = %d, want 200", nodeID, resp.StatusCode)
	}
	var out wire.LoadBeginResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("blocker %s decode load begin: %v", nodeID, err)
	}
	if out.LoadID == "" {
		t.Fatalf("blocker %s load begin returned empty load_id", nodeID)
	}
	held := heldLoad{nodeID: nodeID, token: token, loadID: out.LoadID}
	t.Cleanup(func() {
		// Idempotent if the test already released it.
		_ = finishLoad(context.Background(), h.URL, held)
	})
	return held
}

func finishLoad(ctx context.Context, hubURL string, held heldLoad) error {
	body, err := json.Marshal(wire.LoadFinishRequest{LoadID: held.loadID})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, hubURL+"/v1/load/finish", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+held.token)
	req.Header.Set("X-Node-Id", held.nodeID)
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("load finish status %d", resp.StatusCode)
	}
	return nil
}

func waitNodeStatus(t *testing.T, p *pgxpool.Pool, nodeID, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var got string
	for {
		if err := p.QueryRow(context.Background(),
			`SELECT status FROM hs_node WHERE node_id = $1`, nodeID).Scan(&got); err != nil {
			t.Fatalf("read node status: %v", err)
		}
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("node %s status = %q, want %q after %s", nodeID, got, want, timeout)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestM1E2E_LoadingNodePushesButDoesNotPull(t *testing.T) {
	h := testutil.StartHub(t)
	// Occupy every load slot before the agent starts: the default
	// max_concurrent_loads is 2. The agent's own load is rejected with
	// channel_busy, so it stays in loading until we release a slot.
	block1 := holdLoadSlot(t, h, "blocker1")
	block2 := holdLoadSlot(t, h, "blocker2")

	a := testutil.StartAgents(t, h, 1)[0]
	registerSale(t, h.Pool, "row")
	registerSale(t, a.Pool, "row")
	if err := admin.NewCaptureInstaller(a.Pool).Install(context.Background(), "public.sale"); err != nil {
		t.Fatal(err)
	}
	// The agent hellos needs_load and attempts its load; the hub moves it to
	// loading before rejecting the begin because all slots are held. The failed
	// begin has rolled back its table lock before the insert below can commit.
	waitNodeStatus(t, h.Pool, a.NodeID, "loading", 10*time.Second)

	// The agent's periodic push workers stay off while loading, so a captured
	// write is kept in the spoke outbox until the loader drains it or an
	// explicit push sends it.
	mustExec(t, a.Pool, `INSERT INTO public.sale VALUES (1, 1, 1, 'x')`)
	if n, _ := tableDigest(t, h.Pool); n != 0 {
		t.Fatalf("hub received %d rows before the push, want 0", n)
	}
	var open int
	if err := a.Pool.QueryRow(context.Background(), `SELECT count(*) FROM hs_txn WHERE commit_no IS NOT NULL`).Scan(&open); err != nil {
		t.Fatal(err)
	}
	if open != 1 {
		t.Fatalf("spoke kept %d captured transactions, want 1", open)
	}

	// Pushing is allowed while loading so the loader can drain local writes
	// before taking the snapshot; pulling is still refused with 409.
	if _, err := a.Agent.PushChannel(context.Background(), "trading"); err != nil {
		t.Fatalf("PushChannel while loading: %v", err)
	}
	if n, _ := tableDigest(t, h.Pool); n != 1 {
		t.Fatalf("hub rows after push while loading = %d, want 1", n)
	}
	pullReq, err := http.NewRequestWithContext(context.Background(),
		http.MethodGet, h.URL+"/v1/pull?channel=trading", nil)
	if err != nil {
		t.Fatal(err)
	}
	pullReq.Header.Set("Authorization", "Bearer "+a.Token)
	pullReq.Header.Set("X-Node-Id", a.NodeID)
	pullResp, err := (&http.Client{Timeout: 10 * time.Second}).Do(pullReq)
	if err != nil {
		t.Fatalf("direct pull: %v", err)
	}
	defer func() { _ = pullResp.Body.Close() }()
	if pullResp.StatusCode != http.StatusConflict {
		t.Fatalf("direct pull status = %d, want 409 reload_required", pullResp.StatusCode)
	}
	var env wire.Envelope
	if err := json.NewDecoder(pullResp.Body).Decode(&env); err != nil {
		t.Fatalf("decode pull error envelope: %v", err)
	}
	if env.Error.Code != "reload_required" {
		t.Fatalf("direct pull error code = %q, want reload_required", env.Error.Code)
	}

	// Releasing a load slot lets the agent retry and complete its load; the
	// snapshot includes the pushed row and the node ends active.
	if err := finishLoad(context.Background(), h.URL, block1); err != nil {
		t.Fatalf("release blocker1: %v", err)
	}
	if err := finishLoad(context.Background(), h.URL, block2); err != nil {
		t.Fatalf("release blocker2: %v", err)
	}
	waitDigestEqual(t, a.Pool, h.Pool, 1, 20*time.Second)
	waitNodeStatus(t, h.Pool, a.NodeID, "active", 20*time.Second)
}
