//go:build integration

package sim

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestSimDB_CheckI5ChecksSpokesBeforeHub reproduces the quiesce race that made
// RunDB report I1_spoke_rows_on_hub on seed 2: a hub relay commit created after
// checkI5 had already checked the hub, while the source spoke acked its own
// push before its node was checked. Checking the hub last makes the new relay
// visible to the same check, so quiesce keeps waiting for the other stores to
// pull and apply it.
func TestSimDB_CheckI5ChecksSpokesBeforeHub(t *testing.T) {
	env, ctx := newAdversarialEnv(t, 1, 1)
	env.stopAgents()
	if err := env.stopHub(); err != nil {
		t.Fatalf("stop hub: %v", err)
	}
	hubPool := env.world.Hub.Pool
	spoke := env.world.Spokes[0]

	// Settled starting point: the spoke has a captured commit acked by the
	// hub, and the hub has a relay commit acked by the spoke. The commit ticket
	// assigns commit_no at commit, so read the assigned numbers after seeding.
	if _, err := spoke.Pool.Exec(ctx,
		`INSERT INTO hs_txn (channel, row_count) VALUES ('shared', 1)`); err != nil {
		t.Fatalf("seed spoke hs_txn: %v", err)
	}
	if _, err := hubPool.Exec(ctx,
		`INSERT INTO hs_txn (channel, row_count) VALUES ('shared', 1)`); err != nil {
		t.Fatalf("seed hub hs_txn: %v", err)
	}
	spokeMax, err := maxCommitByChannel(ctx, spoke.Pool)
	if err != nil {
		t.Fatalf("spoke max commit: %v", err)
	}
	hubMax, err := maxCommitByChannel(ctx, hubPool)
	if err != nil {
		t.Fatalf("hub max commit: %v", err)
	}
	if spokeMax["shared"] == 0 || hubMax["shared"] == 0 {
		t.Fatalf("seeded commit numbers = spoke %v hub %v, want nonzero shared", spokeMax, hubMax)
	}
	if _, err := spoke.Pool.Exec(ctx,
		`INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('hub', 'shared', $1)
		 ON CONFLICT (peer, channel) DO UPDATE SET acked_no = EXCLUDED.acked_no`, spokeMax["shared"]); err != nil {
		t.Fatalf("seed spoke cursor: %v", err)
	}
	if _, err := hubPool.Exec(ctx,
		`INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ($1, 'shared', $2)
		 ON CONFLICT (peer, channel) DO UPDATE SET acked_no = EXCLUDED.acked_no`, spoke.ID, hubMax["shared"]); err != nil {
		t.Fatalf("seed hub cursor: %v", err)
	}
	if vs, err := checkI5(ctx, env.world); err != nil || len(vs) != 0 {
		t.Fatalf("initial checkI5 = (%v, %v), want clean", vs, err)
	}

	// Block checkI5 when it reaches the spoke so we can commit a hub relay
	// between the hub check (old order) or the spoke check (new order) and the
	// rest of the scan.
	tx, err := spoke.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin spoke lock tx: %v", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if _, err := tx.Exec(ctx, `LOCK TABLE public.hs_batch IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatalf("lock spoke hs_batch: %v", err)
	}

	type checkResult struct {
		vs  []Violation
		err error
	}
	done := make(chan checkResult, 1)
	go func() {
		vs, err := checkI5(ctx, env.world)
		done <- checkResult{vs: vs, err: err}
	}()

	waitUntil(t, 20*time.Second, "checkI5 blocked on the spoke's hs_batch query", func() (bool, error) {
		var n int
		err := spoke.Pool.QueryRow(ctx, `SELECT count(*)
			FROM pg_stat_activity
			WHERE datname = current_database()
			  AND wait_event_type = 'Lock'`).Scan(&n)
		return n > 0, err
	})

	// The source spoke has already acked its push, so the hub may commit its
	// relay at any time while checkI5 scans the nodes.
	if _, err := hubPool.Exec(ctx,
		`INSERT INTO hs_txn (channel, row_count) VALUES ('shared', 1)`); err != nil {
		t.Fatalf("commit hub relay hs_txn: %v", err)
	}
	afterRelay, err := maxCommitByChannel(ctx, hubPool)
	if err != nil {
		t.Fatalf("hub max commit after relay: %v", err)
	}
	if afterRelay["shared"] <= hubMax["shared"] {
		t.Fatalf("hub relay commit did not advance max: before=%d after=%d", hubMax["shared"], afterRelay["shared"])
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("release spoke lock: %v", err)
	}

	var res checkResult
	select {
	case res = <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("checkI5 did not finish after releasing the spoke lock")
	}
	if res.err != nil {
		t.Fatalf("checkI5 error: %v", res.err)
	}
	if len(res.vs) == 0 {
		t.Fatalf("checkI5 returned no violations after hub relay commit %d landed during the check; want unacked hub cursor store=%s/shared",
			afterRelay["shared"], spoke.ID)
	}
	want := fmt.Sprintf("node=hub table=hs_cursor key=%s/shared acked_no=%d max_commit_no=%d",
		spoke.ID, hubMax["shared"], afterRelay["shared"])
	found := false
	for _, v := range res.vs {
		if strings.Contains(v.Detail, want) {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("checkI5 violations = %+v, want one containing %q", res.vs, want)
	}
}
