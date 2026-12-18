//go:build integration

package admin_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/testutil"
)

func rlExec(t *testing.T, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func rlCount(t *testing.T, pool *pgxpool.Pool, query string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return n
}

func rlStatus(t *testing.T, pool *pgxpool.Pool, node string) string {
	t.Helper()
	var status string
	if err := pool.QueryRow(context.Background(),
		`SELECT status FROM hs_node WHERE node_id = $1`, node).Scan(&status); err != nil {
		t.Fatalf("read status of %s: %v", node, err)
	}
	return status
}

func TestReloadNode_SetsNeedsLoadAndClearsCursors(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	ctx := context.Background()

	if _, err := admin.RegisterNode(ctx, pool, "hub", "hub", nil); err != nil {
		t.Fatalf("register hub: %v", err)
	}
	for _, store := range []string{"store-017", "store-018"} {
		if err := admin.RegisterNodeWithToken(ctx, pool, store, "store", "token-"+store); err != nil {
			t.Fatalf("register %s: %v", store, err)
		}
	}
	rlExec(t, pool, `UPDATE hs_node SET status = 'active' WHERE node_id IN ('store-017', 'store-018')`)

	rlExec(t, pool, `
		INSERT INTO hs_cursor (peer, channel, acked_no) VALUES
		  ('store-017', 'trading', 10),
		  ('store-017', 'catalog', 20),
		  ('store-018', 'trading', 5),
		  ('hub', 'trading', 1)`)
	rlExec(t, pool, `
		INSERT INTO hs_batch
		  (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts, acked_at)
		VALUES
		  ('00000000-0000-0000-0000-000000000001', 'store-017', 'trading', 0, 10, 1, 5, 'acked', 1, now()),
		  ('00000000-0000-0000-0000-000000000002', 'store-017', 'catalog', 0, 20, 1, 5, 'ready', 0, NULL),
		  ('00000000-0000-0000-0000-000000000003', 'store-017', 'shared', 0, 20, 1, 5, 'sent', 1, NULL),
		  ('00000000-0000-0000-0000-000000000004', 'store-017', 'trading', 10, 11, 1, 5, 'failed', 2, NULL),
		  ('00000000-0000-0000-0000-000000000005', 'store-018', 'trading', 0, 5, 1, 5, 'ready', 0, NULL)`)

	if err := admin.ReloadNode(ctx, pool, "store-017"); err != nil {
		t.Fatalf("ReloadNode: %v", err)
	}

	if got := rlStatus(t, pool, "store-017"); got != "needs_load" {
		t.Errorf("store-017 status = %q, want needs_load", got)
	}
	if got := rlStatus(t, pool, "store-018"); got != "active" {
		t.Errorf("store-018 status = %q, want active", got)
	}
	if got := rlStatus(t, pool, "hub"); got != "active" {
		t.Errorf("hub status = %q, want active", got)
	}

	if n := rlCount(t, pool, `SELECT count(*) FROM hs_cursor WHERE peer = 'store-017'`); n != 0 {
		t.Errorf("store-017 cursors = %d, want 0", n)
	}
	if n := rlCount(t, pool, `SELECT count(*) FROM hs_cursor WHERE peer = 'store-018'`); n != 1 {
		t.Errorf("store-018 cursors = %d, want 1", n)
	}
	if n := rlCount(t, pool, `SELECT count(*) FROM hs_cursor WHERE peer = 'hub'`); n != 1 {
		t.Errorf("hub cursors = %d, want 1", n)
	}

	if n := rlCount(t, pool, `
		SELECT count(*) FROM hs_batch
		 WHERE peer = 'store-017' AND status IN ('ready','sent','failed')`); n != 0 {
		t.Errorf("store-017 unacked batches = %d, want 0", n)
	}
	if n := rlCount(t, pool, `
		SELECT count(*) FROM hs_batch
		 WHERE peer = 'store-017' AND status = 'acked'
		   AND batch_id = '00000000-0000-0000-0000-000000000001'`); n != 1 {
		t.Errorf("store-017 acked batch count = %d, want 1 (must be kept)", n)
	}
	if n := rlCount(t, pool, `SELECT count(*) FROM hs_batch WHERE peer = 'store-018'`); n != 1 {
		t.Errorf("store-018 batches = %d, want 1 (untouched)", n)
	}

	// Reloading an already needs_load node is idempotent.
	if err := admin.ReloadNode(ctx, pool, "store-017"); err != nil {
		t.Fatalf("second ReloadNode: %v", err)
	}
}

func TestReloadNode_UnknownAndHubRejected(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	ctx := context.Background()

	if _, err := admin.RegisterNode(ctx, pool, "hub", "hub", nil); err != nil {
		t.Fatalf("register hub: %v", err)
	}
	if err := admin.RegisterNodeWithToken(ctx, pool, "store-017", "store", "token"); err != nil {
		t.Fatalf("register store: %v", err)
	}
	rlExec(t, pool, `UPDATE hs_node SET status = 'active' WHERE node_id = 'store-017'`)
	rlExec(t, pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('hub', 'catalog', 7)`)
	rlExec(t, pool, `
		INSERT INTO hs_batch
		  (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts)
		VALUES
		  ('00000000-0000-0000-0000-000000000010', 'store-017', 'trading', 0, 1, 1, 1, 'ready', 0)`)

	for _, node := range []string{"missing", ""} {
		err := admin.ReloadNode(ctx, pool, node)
		if !errors.Is(err, admin.ErrNodeNotFound) {
			t.Errorf("ReloadNode(%q) err = %v, want ErrNodeNotFound", node, err)
		}
	}
	if got := rlStatus(t, pool, "store-017"); got != "active" {
		t.Errorf("store-017 status after unknown reload = %q, want active", got)
	}
	if n := rlCount(t, pool, `SELECT count(*) FROM hs_batch WHERE peer = 'store-017'`); n != 1 {
		t.Errorf("store-017 batches after unknown reload = %d, want 1", n)
	}

	err := admin.ReloadNode(ctx, pool, "hub")
	if err == nil {
		t.Fatal("ReloadNode(hub) = nil, want error")
	}
	if got := rlStatus(t, pool, "hub"); got != "active" {
		t.Errorf("hub status after rejected reload = %q, want active", got)
	}
	if n := rlCount(t, pool, `SELECT count(*) FROM hs_cursor WHERE peer = 'hub'`); n != 1 {
		t.Errorf("hub cursor rows after rejected reload = %d, want 1", n)
	}
}

func TestReloadNode_SkipOutboxDrainOverrideAndNormalClear(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	ctx := context.Background()
	if _, err := admin.RegisterNode(ctx, pool, "hub", "hub", nil); err != nil {
		t.Fatalf("register hub: %v", err)
	}
	if err := admin.RegisterNodeWithToken(ctx, pool, "store-017", "store", "token"); err != nil {
		t.Fatalf("register store: %v", err)
	}
	rlExec(t, pool, `UPDATE hs_node SET status = 'active' WHERE node_id = 'store-017'`)

	if err := admin.ReloadNodeWithOptions(ctx, pool, "store-017", admin.ReloadOptions{SkipOutboxDrain: true}); err != nil {
		t.Fatalf("ReloadNodeWithOptions skip: %v", err)
	}
	if got := rlStatus(t, pool, "store-017"); got != "needs_load" {
		t.Errorf("status after skip reload = %q, want needs_load", got)
	}
	var value string
	if err := pool.QueryRow(ctx,
		`SELECT value FROM hs_meta WHERE key = 'reload_skip_outbox_drain:store-017'`).Scan(&value); err != nil {
		t.Fatalf("read skip override: %v", err)
	}
	if value != "1" {
		t.Errorf("skip override value = %q, want 1", value)
	}

	if err := admin.ReloadNode(ctx, pool, "store-017"); err != nil {
		t.Fatalf("normal ReloadNode: %v", err)
	}
	if n := rlCount(t, pool,
		`SELECT count(*) FROM hs_meta WHERE key = 'reload_skip_outbox_drain:store-017'`); n != 0 {
		t.Errorf("skip override rows after normal reload = %d, want 0", n)
	}
}

func TestRegisterNode_ClearsStaleSkipOutboxDrainOverride(t *testing.T) {
	cases := []struct {
		name     string
		register func(ctx context.Context, pool *pgxpool.Pool, node string) error
	}{
		{
			name: "RegisterNode",
			register: func(ctx context.Context, pool *pgxpool.Pool, node string) error {
				_, err := admin.RegisterNode(ctx, pool, node, "store", seqReader(0))
				return err
			},
		},
		{
			name: "RegisterNodeWithToken",
			register: func(ctx context.Context, pool *pgxpool.Pool, node string) error {
				return admin.RegisterNodeWithToken(ctx, pool, node, "store", "token-recycled")
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, "hub")
			ctx := context.Background()
			const node = "store-recycled"
			if err := admin.RegisterNodeWithToken(ctx, pool, node, "store", "old-token"); err != nil {
				t.Fatalf("initial register: %v", err)
			}
			rlExec(t, pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, node)
			if err := admin.ReloadNodeWithOptions(ctx, pool, node, admin.ReloadOptions{SkipOutboxDrain: true}); err != nil {
				t.Fatalf("set skip override: %v", err)
			}
			// Simulate a removed node whose override key survived (or a directly
			// deleted hs_node row): the id is now free with stale metadata.
			rlExec(t, pool, `DELETE FROM hs_node WHERE node_id = $1`, node)
			if n := rlCount(t, pool,
				`SELECT count(*) FROM hs_meta WHERE key = 'reload_skip_outbox_drain:' || $1`, node); n != 1 {
				t.Fatalf("stale skip override rows before re-register = %d, want 1", n)
			}
			// A rejected duplicate registration must leave the existing override alone.
			if err := admin.RegisterNodeWithToken(ctx, pool, node, "store", "temp"); err != nil {
				t.Fatalf("re-register for duplicate check: %v", err)
			}
			if err := admin.ReloadNodeWithOptions(ctx, pool, node, admin.ReloadOptions{SkipOutboxDrain: true}); err != nil {
				t.Fatalf("re-set skip override: %v", err)
			}
			if err := admin.RegisterNodeWithToken(ctx, pool, node, "store", "dupe"); !errors.Is(err, admin.ErrNodeExists) {
				t.Fatalf("duplicate register err = %v, want ErrNodeExists", err)
			}
			if n := rlCount(t, pool,
				`SELECT count(*) FROM hs_meta WHERE key = 'reload_skip_outbox_drain:' || $1`, node); n != 1 {
				t.Fatalf("duplicate register cleared skip override: rows = %d, want 1", n)
			}

			// Free the id again and re-register through the tested path; the stale
			// override must be cleared atomically with registration.
			rlExec(t, pool, `DELETE FROM hs_node WHERE node_id = $1`, node)
			if err := tc.register(ctx, pool, node); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if got := rlStatus(t, pool, node); got != "needs_load" {
				t.Errorf("status after re-register = %q, want needs_load", got)
			}
			if n := rlCount(t, pool,
				`SELECT count(*) FROM hs_meta WHERE key = 'reload_skip_outbox_drain:' || $1`, node); n != 0 {
				t.Errorf("skip override rows after re-register = %d, want 0", n)
			}
		})
	}
}
