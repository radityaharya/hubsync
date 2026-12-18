//go:build integration

package hub_test

import (
	"context"
	"crypto/rand"
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/hub"
	"hubsync/internal/testutil"
)

func TestM4Security_TokenRotate_AgentKeepsSyncingDuringGrace(t *testing.T) {
	h := testutil.StartHub(t)
	agents := testutil.StartAgents(t, h, 1)
	testutil.WaitHello(t, 15*time.Second, agents...)
	agent := agents[0]

	var before time.Time
	if err := h.Pool.QueryRow(context.Background(),
		`SELECT last_seen FROM hs_node WHERE node_id = $1`, agent.NodeID).Scan(&before); err != nil {
		t.Fatalf("read last_seen before rotate: %v", err)
	}

	res, err := admin.RotateToken(context.Background(), h.Pool, admin.RotateTokenOptions{
		NodeID: agent.NodeID,
		Grace:  24 * time.Hour,
		Clock:  clock.Real{},
		Rand:   rand.Reader,
	})
	if err != nil {
		t.Fatalf("RotateToken: %v", err)
	}

	// The connected agent still authenticates with its old token during grace.
	deadline := time.Now().Add(15 * time.Second)
	var after time.Time
	for {
		if err := h.Pool.QueryRow(context.Background(),
			`SELECT last_seen FROM hs_node WHERE node_id = $1`, agent.NodeID).Scan(&after); err != nil {
			t.Fatalf("read last_seen after rotate: %v", err)
		}
		if after.After(before) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("agent %s stopped syncing after token rotation (last_seen=%v)", agent.NodeID, after)
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Both tokens are accepted for this node during the grace window.
	if rec := doHello(t, h.Server.Handler(), agent.NodeID, agent.Token, helloBody(t, agent.NodeID, 1)); rec.Code != 200 {
		t.Fatalf("old token status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if rec := doHello(t, h.Server.Handler(), agent.NodeID, res.Token, helloBody(t, agent.NodeID, 1)); rec.Code != 200 {
		t.Fatalf("new token status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
}

func TestM4Security_AuthWithClock_PreviousTokenGrace_Integration(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")

	oldToken, err := admin.RegisterNode(ctx, pool, "store1", "store", rand.Reader)
	if err != nil {
		t.Fatalf("RegisterNode store1: %v", err)
	}
	otherNodeToken, err := admin.RegisterNode(ctx, pool, "store2", "store", rand.Reader)
	if err != nil {
		t.Fatalf("RegisterNode store2: %v", err)
	}
	_ = otherNodeToken

	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: t0}

	rotate := func(grace time.Duration) string {
		t.Helper()
		res, err := admin.RotateToken(ctx, pool, admin.RotateTokenOptions{
			NodeID: "store1", Grace: grace, Clock: clk, Rand: rand.Reader,
		})
		if err != nil {
			t.Fatalf("RotateToken(grace=%s): %v", grace, err)
		}
		return res.Token
	}

	token1 := rotate(24 * time.Hour)
	lookup := hub.NewPoolNodeLookup(pool)
	logger := slog.New(slog.NewJSONHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}))
	handler := hub.AuthWithClock(lookup, logger, clk)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := hub.NodeFromContext(r.Context()); !ok {
			http.Error(w, "no node", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))

	check := func(name, node, token string, want int) {
		t.Helper()
		rec := doHello(t, handler, node, token, helloBody(t, node, 1))
		if rec.Code != want {
			t.Fatalf("%s: status = %d, want %d: %s", name, rec.Code, want, rec.Body.String())
		}
	}

	// Within grace: old and new both work; old token with another node id fails.
	clk.Advance(time.Hour)
	check("old token within grace", "store1", oldToken, 200)
	check("new token", "store1", token1, 200)
	check("old token with another node", "store2", oldToken, 401)
	check("new token with another node", "store2", token1, 401)

	// Rotate again: the oldest token is gone immediately, only the latest
	// previous token plus the new current token work.
	clk.Advance(time.Hour)
	token2 := rotate(2 * time.Hour)
	check("oldest token after second rotate", "store1", oldToken, 401)
	check("first new token now previous", "store1", token1, 200)
	check("second new token", "store1", token2, 200)

	// At the exact expiry instant the previous token is rejected; current works.
	clk.Advance(2 * time.Hour)
	check("previous token at expiry", "store1", token1, 401)
	check("current token after expiry", "store1", token2, 200)

	// Grace 0 revokes the previous token immediately.
	clk.Advance(time.Hour)
	token3 := rotate(0)
	check("previous token revoked by grace 0", "store1", token2, 401)
	check("current token after grace 0", "store1", token3, 200)

	// A malformed previous entry is ignored, never authenticates.
	if _, err := pool.Exec(ctx, `INSERT INTO hs_meta (key, value) VALUES ('token_prev:store1', 'garbage')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`); err != nil {
		t.Fatalf("write malformed prev: %v", err)
	}
	check("malformed previous entry ignored", "store1", token2, 401)
	check("current token with malformed previous", "store1", token3, 200)
}

func TestM4Security_TokenLastUsed_ThrottledOncePerMinute(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	token, err := admin.RegisterNode(ctx, pool, "store1", "store", rand.Reader)
	if err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: t0}
	lookup := hub.NewPoolNodeLookup(pool)
	handler := hub.AuthWithClock(lookup, slog.New(slog.NewJSONHandler(io.Discard, nil)), clk)(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	readUsed := func() string {
		t.Helper()
		var v string
		err := pool.QueryRow(ctx, `SELECT value FROM hs_meta WHERE key = 'token_last_used:store1'`).Scan(&v)
		if err != nil {
			t.Fatalf("read token_last_used: %v", err)
		}
		return v
	}
	hello := func() {
		t.Helper()
		rec := doHello(t, handler, "store1", token, helloBody(t, "store1", 1))
		if rec.Code != http.StatusOK {
			t.Fatalf("hello status = %d: %s", rec.Code, rec.Body.String())
		}
	}
	hello()
	if got, want := readUsed(), t0.Format(time.RFC3339Nano); got != want {
		t.Fatalf("last_used after first auth = %q, want %q", got, want)
	}
	clk.Advance(30 * time.Second)
	hello()
	if got := readUsed(); got != t0.Format(time.RFC3339Nano) {
		t.Errorf("last_used rewritten within a minute: %q", got)
	}
	clk.Advance(31 * time.Second)
	hello()
	if got, want := readUsed(), clk.Now().UTC().Format(time.RFC3339Nano); got != want {
		t.Errorf("last_used after minute = %q, want %q", got, want)
	}
}
