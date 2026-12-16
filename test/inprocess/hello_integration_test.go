//go:build integration

package inprocess_test

import (
	"context"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/clock"
	"hubsync/internal/testutil"
)

func TestM0Gate_HubTwoAgentsHello(t *testing.T) {
	ctx := context.Background()
	h := testutil.StartHub(t)
	agents := testutil.StartAgents(t, h, 2)
	if len(agents) != 2 {
		t.Fatalf("StartAgents(2) returned %d agents", len(agents))
	}
	testutil.WaitHello(t, 10*time.Second, agents...)

	for _, a := range agents {
		if a.Token == "" {
			t.Errorf("agent %s has empty token", a.NodeID)
		}
		var lastSeen *time.Time
		if err := h.Pool.QueryRow(ctx,
			`SELECT last_seen FROM hs_node WHERE node_id = $1`, a.NodeID).Scan(&lastSeen); err != nil {
			t.Fatalf("query hs_node last_seen for %s: %v", a.NodeID, err)
		}
		if lastSeen == nil {
			t.Errorf("hub hs_node.last_seen for %s is NULL after hello", a.NodeID)
		}
	}
}

func TestNewMigratedDB_Settings(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store7")

	// hs_stage exists on connections from the returned pool (db.NewPool AfterConnect).
	var stageRows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_stage`).Scan(&stageRows); err != nil {
		t.Fatalf("select from hs_stage: %v", err)
	}

	// A fresh connection outside the pool must see the ALTER DATABASE settings.
	conn, err := pgx.Connect(ctx, testutil.DSN(t, pool))
	if err != nil {
		t.Fatalf("connect fresh conn: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	var nodeID, maxTxnRows, crossChannel string
	if err := conn.QueryRow(ctx, `SELECT current_setting('hubsync.node_id')`).Scan(&nodeID); err != nil {
		t.Fatalf("current_setting hubsync.node_id: %v", err)
	}
	if nodeID != "store7" {
		t.Errorf("hubsync.node_id = %q, want store7", nodeID)
	}
	if err := conn.QueryRow(ctx, `SELECT current_setting('hubsync.max_txn_rows')`).Scan(&maxTxnRows); err != nil {
		t.Fatalf("current_setting hubsync.max_txn_rows: %v", err)
	}
	if maxTxnRows != "500000" {
		t.Errorf("hubsync.max_txn_rows = %q, want 500000", maxTxnRows)
	}
	if err := conn.QueryRow(ctx, `SELECT current_setting('hubsync.cross_channel')`).Scan(&crossChannel); err != nil {
		t.Fatalf("current_setting hubsync.cross_channel: %v", err)
	}
	if crossChannel != "reject" {
		t.Errorf("hubsync.cross_channel = %q, want reject", crossChannel)
	}
}

func TestStartHub_SecondHubIsolated(t *testing.T) {
	ctx := context.Background()

	h1 := testutil.StartHub(t)
	a1 := testutil.StartAgents(t, h1, 2)
	testutil.WaitHello(t, 10*time.Second, a1...)

	h2Pool := testutil.NewMigratedDB(t, "hub")
	h2 := testutil.StartHub(t, testutil.WithHubPool(h2Pool), testutil.WithHubClock(&clock.Fake{
		T: time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC),
	}))
	if h2.Pool != h2Pool {
		t.Fatal("WithHubPool was not applied")
	}
	a2 := testutil.StartAgents(t, h2, 1,
		testutil.WithAgentClock(&clock.Fake{T: time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)}),
		testutil.WithAgentRand(rand.New(rand.NewPCG(1, 2))),
		testutil.WithAgentPollInterval(25*time.Millisecond),
	)
	testutil.WaitHello(t, 10*time.Second, a2...)

	if h1.URL == h2.URL {
		t.Fatalf("two hubs got the same URL %s", h1.URL)
	}
	if h1.Pool == h2.Pool {
		t.Fatal("two hubs share a pool")
	}

	for _, hb := range []struct {
		name   string
		hub    *testutil.Hub
		agents []*testutil.Agent
	}{
		{name: "h1", hub: h1, agents: a1},
		{name: "h2", hub: h2, agents: a2},
	} {
		for _, a := range hb.agents {
			var lastSeen *time.Time
			if err := hb.hub.Pool.QueryRow(ctx,
				`SELECT last_seen FROM hs_node WHERE node_id = $1`, a.NodeID).Scan(&lastSeen); err != nil {
				t.Fatalf("%s query last_seen for %s: %v", hb.name, a.NodeID, err)
			}
			if lastSeen == nil {
				t.Errorf("%s hub hs_node.last_seen for %s is NULL", hb.name, a.NodeID)
			}
		}
	}
	// h2 only has store1, so store2 from h1 must not appear in h2's database.
	var n int
	if err := h2.Pool.QueryRow(ctx,
		`SELECT count(*) FROM hs_node WHERE node_id = 'store2'`).Scan(&n); err != nil {
		t.Fatalf("query h2 store2: %v", err)
	}
	if n != 0 {
		t.Errorf("h2 hub database contains store2 from h1 (not isolated)")
	}
}

func TestStartHub_CleanupPrompt(t *testing.T) {
	var beforeCleanup time.Time
	t.Run("run", func(t *testing.T) {
		defer func() { beforeCleanup = time.Now() }()
		h := testutil.StartHub(t)
		agents := testutil.StartAgents(t, h, 1)
		testutil.WaitHello(t, 10*time.Second, agents...)
	})
	if beforeCleanup.IsZero() {
		t.Fatal("subtest did not reach cleanup")
	}
	if elapsed := time.Since(beforeCleanup); elapsed > 5*time.Second {
		t.Fatalf("cleanup took %s, want < 5s", elapsed)
	}
}
