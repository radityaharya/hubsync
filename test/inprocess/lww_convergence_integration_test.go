//go:build integration

package inprocess_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/syncconf"
	"hubsync/internal/testutil"
)

const lwwCustomerDDL = `CREATE TABLE public.customer (
	customer_id text PRIMARY KEY,
	name        text NOT NULL,
	updated_at  timestamptz NOT NULL,
	updated_by  text NOT NULL,
	deleted_at  timestamptz
)`

const lwwCustomerConfig = `version: 1
channels:
  shared:
    priority: 30
tables:
  public.customer:
    channel: shared
    capture: row
routes:
  - tables: [public.customer]
    flows: [store->hub, hub->store, store->store]
    lww: true
`

func lwwDigest(t testing.TB, p *pgxpool.Pool) (int64, string) {
	t.Helper()
	var n int64
	var sum string
	err := p.QueryRow(context.Background(),
		`SELECT count(*), coalesce(md5(string_agg(to_jsonb(t)::text, '|' ORDER BY customer_id)), '')
		   FROM public.customer t`).Scan(&n, &sum)
	if err != nil {
		t.Fatalf("lww digest: %v", err)
	}
	return n, sum
}

func lwwName(t testing.TB, p *pgxpool.Pool) string {
	t.Helper()
	var name string
	err := p.QueryRow(context.Background(),
		`SELECT name FROM public.customer WHERE customer_id = 'c1'`).Scan(&name)
	if err != nil {
		return ""
	}
	return name
}

func lwwWaitConverged(t testing.TB, timeout time.Duration, hub *pgxpool.Pool, agents []*testutil.Agent, wantName string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		hn, hm := lwwDigest(t, hub)
		ok := hn == 1 && lwwName(t, hub) == wantName
		names := map[string]string{"hub": lwwName(t, hub)}
		for _, a := range agents {
			an, am := lwwDigest(t, a.Pool)
			name := lwwName(t, a.Pool)
			names[a.NodeID] = name
			if an != hn || am != hm || name != wantName {
				ok = false
			}
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("LWW not converged after %s: want name=%q, hub=(%d,%s,%q), names=%v",
				timeout, wantName, hn, hm, names["hub"], names)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestLWW_BehindClockEditConverges: store2 applies a newer row from store1 and
// then writes a local edit stamped earlier (a lagging/behind clock, simulated
// by bypassing hs_touch). The hub keeps store1's newer row (local_won) and
// must relay its own winning row back to store2 with origin=hub so store2
// converges too, while ordinary relayed rows keep their origin and never echo
// to their origin node.
func TestLWW_BehindClockEditConverges(t *testing.T) {
	ctx := context.Background()
	f, err := syncconf.Parse([]byte(lwwCustomerConfig))
	if err != nil {
		t.Fatalf("parse sync config: %v", err)
	}

	h := testutil.StartHub(t)
	agents := testutil.StartAgents(t, h, 2, testutil.WithAgentPollInterval(150*time.Millisecond))
	store1, store2 := agents[0], agents[1]

	relayExec(t, h.Pool, lwwCustomerDDL)
	for _, a := range agents {
		relayExec(t, a.Pool, lwwCustomerDDL)
	}
	relayExec(t, h.Pool, `INSERT INTO hs_channel (channel, priority) VALUES ('shared', 30)`)
	relayExec(t, h.Pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.customer', 'shared', 'row', ARRAY['customer_id'])`)
	if _, err := admin.Apply(ctx, h.Pool, f, admin.ApplyOptions{Confirm: true}); err != nil {
		t.Fatalf("admin apply: %v", err)
	}
	for _, a := range agents {
		a := a
		relayWaitFor(t, 10*time.Second, a.NodeID+" capture triggers", func() bool {
			return relayCount(t, a.Pool, `
				SELECT count(*)
				  FROM pg_trigger tg
				  JOIN pg_class c ON c.oid = tg.tgrelid
				  JOIN pg_namespace ns ON ns.oid = c.relnamespace
				 WHERE ns.nspname = 'public' AND c.relname = 'customer'
				   AND NOT tg.tgisinternal`) >= 2
		})
		relayWaitFor(t, 10*time.Second, a.NodeID+" touch trigger", func() bool {
			return relayCount(t, a.Pool, `
				SELECT count(*) FROM pg_trigger tg
				  JOIN pg_class c ON c.oid = tg.tgrelid
				  JOIN pg_namespace ns ON ns.oid = c.relnamespace
				 WHERE ns.nspname = 'public' AND c.relname = 'customer'
				   AND tg.tgname = 'hs_touch'`) == 1
		})
	}
	for _, a := range agents {
		relayExec(t, h.Pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, a.NodeID)
	}
	for _, a := range agents {
		a := a
		relayWaitFor(t, 10*time.Second, a.NodeID+" active hello", func() bool {
			resp, _, ok := a.Agent.LastHello()
			return ok && resp.NodeStatus == "active"
		})
	}

	relayExec(t, store1.Pool, fmt.Sprintf(`INSERT INTO public.customer (customer_id, name, updated_at, updated_by)
		VALUES ('c1', 'from-store1', '2000-01-01T00:00:00Z', 'caller')`))
	lwwWaitConverged(t, 30*time.Second, h.Pool, agents, "from-store1")

	relayExec(t, store1.Pool, `UPDATE public.customer SET name = 'winner' WHERE customer_id = 'c1'`)
	lwwWaitConverged(t, 30*time.Second, h.Pool, agents, "winner")

	var winnerAt time.Time
	if err := h.Pool.QueryRow(ctx, `SELECT updated_at FROM public.customer WHERE customer_id = 'c1'`).Scan(&winnerAt); err != nil {
		t.Fatalf("read hub winning updated_at: %v", err)
	}

	// store2's clock lags: its local edit gets an earlier updated_at than the
	// row it already applied, so the hub rejects it with local_won.
	relayExec(t, store2.Pool, `ALTER TABLE public.customer DISABLE TRIGGER hs_touch`)
	relayExec(t, store2.Pool, `UPDATE public.customer
		SET name = 'stale-edit', updated_at = $1, updated_by = 'store2'
		WHERE customer_id = 'c1'`, winnerAt.Add(-time.Hour))

	lwwWaitConverged(t, 20*time.Second, h.Pool, agents, "winner")

	// The losing row was logged at the hub and the hub relayed its own winning
	// row with origin=hub so store2 could converge.
	relayWaitFor(t, 10*time.Second, "hub conflict log local_won", func() bool {
		return relayCount(t, h.Pool, `SELECT count(*) FROM hs_conflict_log
			WHERE table_name = 'public.customer' AND decision = 'local_won' AND origin = 'store2'`) == 1
	})
	relayWaitFor(t, 10*time.Second, "hub winning row relayed with origin hub", func() bool {
		return relayCount(t, h.Pool, `SELECT count(*) FROM hs_outbox
			WHERE table_name = 'public.customer' AND origin = 'hub'
			  AND row_data->>'name' = 'winner'`) >= 1
	})
	// Ordinary rows still keep their origin: store1's winning update stays
	// origin store1 and is never sent back to store1.
	if got := relayCount(t, h.Pool, `SELECT count(*) FROM hs_outbox
		WHERE table_name = 'public.customer' AND origin = 'store1' AND row_data->>'name' = 'winner'`); got != 1 {
		t.Fatalf("hub outbox rows for store1 winner = %d, want 1 with origin store1", got)
	}
}
