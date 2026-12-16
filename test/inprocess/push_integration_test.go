//go:build integration

package inprocess_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/testutil"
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
	// needs_load, and the hub refuses pushes (409 reload_required) until then.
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

func TestM1E2E_NodeNeedsLoadDoesNotPush(t *testing.T) {
	h := testutil.StartHub(t)
	a := testutil.StartAgents(t, h, 1)[0]
	registerSale(t, h.Pool, "row")
	registerSale(t, a.Pool, "row")
	if err := admin.NewCaptureInstaller(a.Pool).Install(context.Background(), "public.sale"); err != nil {
		t.Fatal(err)
	}
	testutil.WaitHello(t, 10*time.Second, a)
	// status stays needs_load on the hub
	mustExec(t, a.Pool, `INSERT INTO public.sale VALUES (1, 1, 1, 'x')`)
	time.Sleep(2 * time.Second)
	if n, _ := tableDigest(t, h.Pool); n != 0 {
		t.Fatalf("hub received %d rows from a node in needs_load, want 0", n)
	}
	var open int
	if err := a.Pool.QueryRow(context.Background(), `SELECT count(*) FROM hs_txn WHERE commit_no IS NOT NULL`).Scan(&open); err != nil {
		t.Fatal(err)
	}
	if open != 1 {
		t.Fatalf("spoke kept %d captured transactions, want 1 (outbox must keep growing)", open)
	}
	// activating the node releases the backlog
	mustExec(t, h.Pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, a.NodeID)
	waitDigestEqual(t, a.Pool, h.Pool, 1, 20*time.Second)
}
