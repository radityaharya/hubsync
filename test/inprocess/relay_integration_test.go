//go:build integration

package inprocess_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/syncconf"
	"hubsync/internal/testutil"
)

const relayTableDDL = `CREATE TABLE public.shared_item (
	id   int PRIMARY KEY,
	note text NOT NULL
)`

const relaySyncConfig = `version: 1
channels:
  trading:
    priority: 20
tables:
  public.shared_item:
    channel: trading
    capture: row
routes:
  - tables: [public.shared_item]
    flows: [store->hub, store->store]
`

func relayExec(t testing.TB, p *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := p.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func relayCount(t testing.TB, p *pgxpool.Pool, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := p.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return n
}

func relayWaitFor(t testing.TB, timeout time.Duration, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if fn() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func relayDigest(t testing.TB, p *pgxpool.Pool) (int64, string) {
	t.Helper()
	var n int64
	var sum string
	err := p.QueryRow(context.Background(),
		`SELECT count(*), coalesce(md5(string_agg(to_jsonb(t)::text, '|' ORDER BY id)), '')
		   FROM public.shared_item t`).Scan(&n, &sum)
	if err != nil {
		t.Fatalf("relay digest: %v", err)
	}
	return n, sum
}

func relayWaitConverged(
	t testing.TB,
	timeout time.Duration,
	hub *pgxpool.Pool,
	agents []*testutil.Agent,
	wantRows int64,
	wantNote string,
) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		hn, hm := relayDigest(t, hub)
		notes := map[string]string{"hub": relayNote(t, hub)}
		ok := hn == wantRows && notes["hub"] == wantNote
		for _, a := range agents {
			an, am := relayDigest(t, a.Pool)
			note := relayNote(t, a.Pool)
			notes[a.NodeID] = note
			if an != wantRows || am != hm || note != wantNote {
				ok = false
			}
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("relay not converged after %s: want rows=%d note=%q, hub=(%d,%s,%q), notes=%v",
				timeout, wantRows, wantNote, hn, hm, notes["hub"], notes)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func relayNote(t testing.TB, p *pgxpool.Pool) string {
	t.Helper()
	var note string
	err := p.QueryRow(context.Background(),
		`SELECT note FROM public.shared_item WHERE id = 1`).Scan(&note)
	if err != nil {
		return ""
	}
	return note
}

func TestTROUTE1_RelayReachesOthersNeverOrigin(t *testing.T) {
	ctx := context.Background()
	f, err := syncconf.Parse([]byte(relaySyncConfig))
	if err != nil {
		t.Fatalf("parse sync config: %v", err)
	}

	h := testutil.StartHub(t)
	agents := testutil.StartAgents(t, h, 3, testutil.WithAgentPollInterval(200*time.Millisecond))
	store1, store2, store3 := agents[0], agents[1], agents[2]

	relayExec(t, h.Pool, relayTableDDL)
	for _, a := range agents {
		relayExec(t, a.Pool, relayTableDDL)
	}
	// Pre-register the channel and table with pk_cols: admin apply preserves
	// pk_cols on update, and agent capture install checks it against the
	// catalog.
	relayExec(t, h.Pool, `INSERT INTO hs_channel (channel, priority) VALUES ('trading', 20)`)
	relayExec(t, h.Pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.shared_item', 'trading', 'row', ARRAY['id'])`)
	res, err := admin.Apply(ctx, h.Pool, f, admin.ApplyOptions{Confirm: true})
	if err != nil {
		t.Fatalf("admin apply: %v", err)
	}

	for _, a := range agents {
		a := a
		relayWaitFor(t, 10*time.Second, a.NodeID+" config sync", func() bool {
			return relayCount(t, a.Pool, `SELECT coalesce(
				(SELECT value::bigint FROM hs_meta WHERE key = 'config_version'), 0)`) == res.ConfigVersion
		})
		relayWaitFor(t, 10*time.Second, a.NodeID+" capture triggers", func() bool {
			return relayCount(t, a.Pool, `
				SELECT count(*)
				  FROM pg_trigger tg
				  JOIN pg_class c ON c.oid = tg.tgrelid
				  JOIN pg_namespace ns ON ns.oid = c.relnamespace
				 WHERE ns.nspname = 'public' AND c.relname = 'shared_item'
				   AND NOT tg.tgisinternal`) >= 2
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

	// store1 writes the relay table row.
	relayExec(t, store1.Pool, `INSERT INTO public.shared_item (id, note) VALUES (1, 'from-store1')`)
	relayWaitConverged(t, 30*time.Second, h.Pool, agents, 1, "from-store1")

	// The hub relayed the row with the original origin and took its own commit
	// ticket for the relay transaction.
	if got := relayCount(t, h.Pool, `SELECT count(*) FROM hs_outbox
		WHERE origin = 'store1' AND table_name = 'public.shared_item' AND op = 'I'`); got != 1 {
		t.Fatalf("hub relay outbox rows for store1 insert = %d, want 1", got)
	}
	if got := relayCount(t, h.Pool, `SELECT count(*) FROM hs_txn
		WHERE channel = 'trading' AND commit_no IS NOT NULL AND row_count = 1`); got != 1 {
		t.Fatalf("hub committed relay transactions = %d, want 1", got)
	}

	// store1 never receives its own change back: the hub cuts a batch for
	// store1, the routing predicate leaves it empty, and the hub acks it.
	relayWaitFor(t, 10*time.Second, "hub cursor for store1 advances past relay commit", func() bool {
		maxNo := relayCount(t, h.Pool, `SELECT coalesce(max(commit_no), 0) FROM hs_txn
			WHERE channel = 'trading' AND commit_no IS NOT NULL`)
		acked := relayCount(t, h.Pool, `SELECT coalesce(
			(SELECT acked_no FROM hs_cursor WHERE peer = 'store1' AND channel = 'trading'), 0)`)
		open := relayCount(t, h.Pool, `SELECT count(*) FROM hs_batch
			WHERE peer = 'store1' AND channel = 'trading' AND status <> 'acked'`)
		return maxNo > 0 && acked >= maxNo && open == 0
	})
	if got := relayCount(t, store1.Pool, `SELECT count(*) FROM hs_applied_batch WHERE peer = 'hub'`); got != 0 {
		t.Fatalf("store1 applied %d hub batches, want 0 (no echo back to origin)", got)
	}
	if got := relayCount(t, store1.Pool, `SELECT count(*) FROM hs_outbox
		WHERE origin <> 'store1'`); got != 0 {
		t.Fatalf("store1 has %d captured non-local rows, want 0", got)
	}
	if got := relayCount(t, store2.Pool, `SELECT count(*) FROM hs_applied_batch WHERE peer = 'hub'`); got < 1 {
		t.Fatalf("store2 applied hub batches = %d, want >= 1", got)
	}
	if got := relayCount(t, store3.Pool, `SELECT count(*) FROM hs_applied_batch WHERE peer = 'hub'`); got < 1 {
		t.Fatalf("store3 applied hub batches = %d, want >= 1", got)
	}

	// store2 updates the same row; the update propagates to store1 and store3
	// through the hub relay, never back to store2 as an echo.
	relayExec(t, store2.Pool, `UPDATE public.shared_item SET note = 'from-store2' WHERE id = 1`)
	relayWaitConverged(t, 30*time.Second, h.Pool, agents, 1, "from-store2")

	if got := relayCount(t, h.Pool, `SELECT count(*) FROM hs_outbox
		WHERE origin = 'store2' AND table_name = 'public.shared_item' AND op = 'U'`); got != 1 {
		t.Fatalf("hub relay outbox rows for store2 update = %d, want 1", got)
	}
	if got := relayCount(t, h.Pool, `SELECT count(*) FROM hs_txn
		WHERE channel = 'trading' AND commit_no IS NOT NULL`); got != 2 {
		t.Fatalf("hub committed relay transactions = %d, want 2", got)
	}

	// Final digests equal on all three spokes and the hub.
	hn, hm := relayDigest(t, h.Pool)
	for _, a := range agents {
		an, am := relayDigest(t, a.Pool)
		if an != hn || am != hm {
			t.Fatalf("%s digest=(%d,%s) differs from hub (%d,%s)", a.NodeID, an, am, hn, hm)
		}
	}
}
