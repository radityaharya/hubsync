//go:build integration

package admin_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/db"
	"hubsync/internal/testutil"
)

func lwwPurgeExec(t *testing.T, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func lwwPurgeCount(t *testing.T, pool *pgxpool.Pool, query string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return n
}

func lwwSeedDeleteTxn(t *testing.T, ctx context.Context, pool *pgxpool.Pool, commitNo int64, id string, deletedAt, updatedAt time.Time, updatedBy string) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed tx: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', $1, true)`, strconv.FormatInt(commitNo, 10)); err != nil {
		t.Fatalf("set commit_no: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.rows_shared', '1', true)`); err != nil {
		t.Fatalf("set rows: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO hs_txn (channel) VALUES ('shared')`); err != nil {
		t.Fatalf("insert hs_txn: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
		VALUES ('shared', 'store1', 'public.customer', 'U',
		        jsonb_build_object('customer_id', $1::text),
		        jsonb_build_object('customer_id', $1::text, 'name', 'x',
		                           'updated_at', $2::timestamptz,
		                           'updated_by', $3::text,
		                           'deleted_at', $4::timestamptz))`,
		id, updatedAt, updatedBy, deletedAt); err != nil {
		t.Fatalf("insert hs_outbox: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed tx: %v", err)
	}
}

func lwwInsertTombstone(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id string, deletedAt, updatedAt time.Time, updatedBy string) {
	t.Helper()
	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO public.customer
			(customer_id, name, updated_at, updated_by, deleted_at)
			VALUES ($1, 'x', $3, $4, $2)`, id, deletedAt, updatedAt, updatedBy)
		return err
	})
	if err != nil {
		t.Fatalf("insert tombstone %s: %v", id, err)
	}
}

func setupLWWPurgeDB(t *testing.T, nodeID string) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, nodeID)
	lwwPurgeExec(t, pool, `CREATE TABLE public.customer (
		customer_id text PRIMARY KEY,
		name text NOT NULL,
		updated_at timestamptz NOT NULL,
		updated_by text NOT NULL,
		deleted_at timestamptz
	)`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('shared')`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.customer', 'shared', 'row', ARRAY['customer_id'])`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww)
		VALUES ('public.customer', 'store', 'hub', true),
		       ('public.customer', 'store', 'store', true),
		       ('public.customer', 'hub', 'store', true)`)
	if nodeID == "hub" {
		if err := admin.NewCaptureInstaller(pool).Install(ctx, "public.customer"); err != nil {
			t.Fatalf("install capture: %v", err)
		}
	}
	return pool
}

func TestPurgeTombstones_DryRunDefaultAndPeerAckProof(t *testing.T) {
	ctx := context.Background()
	pool := setupLWWPurgeDB(t, "hub")
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: now}
	oldDeleted := now.Add(-10 * 24 * time.Hour)
	oldVersion := oldDeleted
	recent := now.Add(-time.Hour)

	lwwPurgeExec(t, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES
		('hub', 'hub', 'active'), ('store1', 'store', 'active'),
		('store2', 'store', 'active'), ('store3', 'store', 'disabled'),
		('store4', 'store', 'needs_load'), ('store5', 'store', 'blocked'),
		('store6', 'store', 'disabled')`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES
		('store1', 'shared', 6), ('store2', 'shared', 5), ('store3', 'shared', 6),
		('store4', 'shared', 0)`)
	// store3 is paused but fresh (within max_outbox_age): it holds the floor.
	// store5 (blocked) and store6 (disabled) have been offline past
	// max_outbox_age with no cursor (= 0). The channel purge watermark is 6, so
	// both cursors are below it: the delivery-gap check forces them to load
	// before consuming incremental rows, so they do not hold the floor.
	lwwPurgeExec(t, pool, `INSERT INTO hs_meta (key, value) VALUES
		('purge_watermark', '1'), ('purge_watermark:shared', '6')`)
	fresh := now.Add(-time.Hour)
	stale := now.Add(-30 * 24 * time.Hour)
	lwwPurgeExec(t, pool, `UPDATE hs_node SET last_seen = $1, created_at = $1 WHERE node_id = 'store3'`, fresh)
	lwwPurgeExec(t, pool, `UPDATE hs_node SET last_seen = $1, created_at = $1 WHERE node_id IN ('store5', 'store6')`, stale)

	lwwInsertTombstone(t, ctx, pool, "c1", oldDeleted, oldVersion, "store1")
	lwwInsertTombstone(t, ctx, pool, "c2", oldDeleted, oldVersion, "store1")
	lwwInsertTombstone(t, ctx, pool, "c3", recent, recent, "store1")
	lwwInsertTombstone(t, ctx, pool, "c4", oldDeleted, oldVersion, "store1")
	lwwSeedDeleteTxn(t, ctx, pool, 5, "c1", oldDeleted, oldVersion, "store1")
	lwwSeedDeleteTxn(t, ctx, pool, 6, "c2", oldDeleted, oldVersion, "store1")
	lwwSeedDeleteTxn(t, ctx, pool, 7, "c3", recent, recent, "store1")
	// c4 has no retained deletion commit: cannot be proven.

	outboxBefore := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_outbox`)
	txnBefore := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_txn`)

	// Dry run is the default: nothing is deleted.
	res, err := admin.PurgeTombstones(ctx, pool, admin.PurgeTombstonesOptions{
		OlderThan: 7 * 24 * time.Hour, Clock: clk,
	})
	if err != nil {
		t.Fatalf("dry run PurgeTombstones: %v", err)
	}
	if res.Scanned != 3 || res.WouldDelete != 1 || res.Deleted != 0 || res.Refused != 2 {
		t.Fatalf("dry run result = %+v, want scanned=3 would=1 deleted=0 refused=2", res)
	}
	if res.Refusals["peer_unacked:store2"] != 1 || res.Refusals["delete_commit_not_retained"] != 1 {
		t.Fatalf("dry run refusals = %+v", res.Refusals)
	}
	for _, peer := range []string{"store5", "store6"} {
		if n := res.Refusals["peer_unacked:"+peer]; n != 0 {
			t.Fatalf("stale %s blocked tombstone purge: %+v", peer, res.Refusals)
		}
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM public.customer`); got != 4 {
		t.Fatalf("customer rows after dry run = %d, want 4", got)
	}

	// Confirm deletes only c1: c2 is not acked by store2, c4 unprovable, c3 recent.
	res, err = admin.PurgeTombstones(ctx, pool, admin.PurgeTombstonesOptions{
		OlderThan: 7 * 24 * time.Hour, Confirm: true, By: "alice", Clock: clk,
	})
	if err != nil {
		t.Fatalf("confirm PurgeTombstones: %v", err)
	}
	if res.Deleted != 1 || res.WouldDelete != 1 || res.Refused != 2 {
		t.Fatalf("confirm result = %+v, want deleted=1 refused=2", res)
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM public.customer WHERE customer_id = 'c1'`); got != 0 {
		t.Fatalf("c1 still present after purge")
	}
	for _, id := range []string{"c2", "c3", "c4"} {
		if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM public.customer WHERE customer_id = $1`, id); got != 1 {
			t.Fatalf("%s rows = %d, want still present", id, got)
		}
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_outbox`); got != outboxBefore {
		t.Fatalf("hs_outbox rows after hard delete = %d, want %d (must not be captured)", got, outboxBefore)
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_txn`); got != txnBefore {
		t.Fatalf("hs_txn rows after hard delete = %d, want %d (must not be captured)", got, txnBefore)
	}

	// A fresh paused (disabled) peer still holds the floor, like the janitor
	// purge: it resumes incrementally and must receive the deletion. Stale
	// blocked/disabled peers whose cursor is below the channel purge watermark
	// (store5/store6) and a needs_load peer (store4) do not block.
	lwwPurgeExec(t, pool, `UPDATE hs_cursor SET acked_no = 5 WHERE peer = 'store3'`)
	lwwPurgeExec(t, pool, `UPDATE hs_cursor SET acked_no = 6 WHERE peer = 'store2'`)
	res, err = admin.PurgeTombstones(ctx, pool, admin.PurgeTombstonesOptions{OlderThan: 7 * 24 * time.Hour, Clock: clk})
	if err != nil {
		t.Fatalf("dry run with paused peer behind: %v", err)
	}
	if res.WouldDelete != 0 || res.Refusals["peer_unacked:store3"] != 1 {
		t.Fatalf("dry run with paused peer behind = %+v, want c2 refused by store3", res)
	}
	lwwPurgeExec(t, pool, `UPDATE hs_cursor SET acked_no = 6 WHERE peer = 'store3'`)
	res, err = admin.PurgeTombstones(ctx, pool, admin.PurgeTombstonesOptions{
		OlderThan: 7 * 24 * time.Hour, Confirm: true, By: "bob", Clock: clk,
	})
	if err != nil {
		t.Fatalf("second confirm PurgeTombstones: %v", err)
	}
	if res.Deleted != 1 || res.Refusals["delete_commit_not_retained"] != 1 {
		t.Fatalf("second confirm result = %+v, want deleted=1 with only c4 refused", res)
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM public.customer WHERE customer_id = 'c2'`); got != 0 {
		t.Fatalf("c2 still present after store2 acked")
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM public.customer WHERE customer_id = 'c4'`); got != 1 {
		t.Fatalf("unprovable c4 was deleted")
	}
}

func TestPurgeTombstones_StalePeerFloorRules(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: now}
	oldDeleted := now.Add(-10 * 24 * time.Hour)
	stale := now.Add(-30 * 24 * time.Hour)
	fresh := now.Add(-time.Hour)
	ptr := func(v int64) *int64 { return &v }
	ptrS := func(v string) *string { return &v }

	cases := []struct {
		name        string
		status      string
		recent      bool
		cursor      *int64
		watermark   *string
		wantRefusal string
	}{
		{
			name:   "stale blocked cursor at watermark holds floor",
			status: "blocked", cursor: ptr(3), watermark: ptrS("3"),
			wantRefusal: "peer_unacked:store1",
		},
		{
			name:   "stale disabled cursor above watermark holds floor",
			status: "disabled", cursor: ptr(4), watermark: ptrS("3"),
			wantRefusal: "peer_unacked:store1",
		},
		{
			name:   "stale blocked no watermark holds floor",
			status: "blocked", cursor: ptr(2), watermark: nil,
			wantRefusal: "peer_unacked:store1",
		},
		{
			name:   "stale disabled no cursor no watermark holds floor",
			status: "disabled", cursor: nil, watermark: nil,
			wantRefusal: "peer_unacked:store1",
		},
		{
			name:   "stale disabled malformed watermark holds floor",
			status: "disabled", cursor: ptr(0), watermark: ptrS("not-a-number"),
			wantRefusal: "peer_unacked:store1",
		},
		{
			name:   "stale blocked cursor below watermark allows delete",
			status: "blocked", cursor: ptr(2), watermark: ptrS("6"),
			wantRefusal: "",
		},
		{
			name:   "stale disabled no cursor below watermark allows delete",
			status: "disabled", cursor: nil, watermark: ptrS("6"),
			wantRefusal: "",
		},
		{
			name:   "active below watermark holds floor",
			status: "active", cursor: ptr(4), watermark: ptrS("10"),
			wantRefusal: "peer_unacked:store1",
		},
		{
			name:   "recent disabled below watermark holds floor",
			status: "disabled", recent: true, cursor: ptr(4), watermark: ptrS("10"),
			wantRefusal: "peer_unacked:store1",
		},
		{
			name:   "recent blocked below watermark holds floor",
			status: "blocked", recent: true, cursor: ptr(4), watermark: ptrS("10"),
			wantRefusal: "peer_unacked:store1",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			pool := setupLWWPurgeDB(t, "hub")
			lwwPurgeExec(t, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES
				('hub', 'hub', 'active'), ('store1', 'store', $1)`, tc.status)
			seen := stale
			if tc.recent {
				seen = fresh
			}
			lwwPurgeExec(t, pool, `UPDATE hs_node SET last_seen = $1, created_at = $1 WHERE node_id = 'store1'`, seen)
			if tc.cursor != nil {
				lwwPurgeExec(t, pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', 'shared', $1)`, *tc.cursor)
			}
			if tc.watermark != nil {
				lwwPurgeExec(t, pool, `INSERT INTO hs_meta (key, value) VALUES
					('purge_watermark', '1'), ('purge_watermark:shared', $1)`, *tc.watermark)
			}
			lwwInsertTombstone(t, ctx, pool, "c1", oldDeleted, oldDeleted, "store1")
			lwwSeedDeleteTxn(t, ctx, pool, 5, "c1", oldDeleted, oldDeleted, "store1")

			res, err := admin.PurgeTombstones(ctx, pool, admin.PurgeTombstonesOptions{
				OlderThan: 7 * 24 * time.Hour, Confirm: true, By: "alice", Clock: clk,
			})
			if err != nil {
				t.Fatalf("PurgeTombstones: %v", err)
			}
			if tc.wantRefusal == "" {
				if res.Deleted != 1 || res.Refused != 0 {
					t.Fatalf("result = %+v, want deleted=1 refused=0", res)
				}
				if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM public.customer WHERE customer_id = 'c1'`); got != 0 {
					t.Fatalf("c1 still present after allowed delete")
				}
				return
			}
			if res.Deleted != 0 || res.Refused != 1 || res.Refusals[tc.wantRefusal] != 1 {
				t.Fatalf("result = %+v, want deleted=0 refused=1 refusal %q", res, tc.wantRefusal)
			}
			if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM public.customer WHERE customer_id = 'c1'`); got != 1 {
				t.Fatalf("c1 deleted despite refusal")
			}
		})
	}
}

func TestPurgeTombstones_RefusesSpokeAndInvalidRetention(t *testing.T) {
	ctx := context.Background()
	hub := setupLWWPurgeDB(t, "hub")
	if _, err := admin.PurgeTombstones(ctx, hub, admin.PurgeTombstonesOptions{OlderThan: 0}); !errors.Is(err, admin.ErrTombstoneRetentionInvalid) {
		t.Fatalf("zero retention err = %v, want ErrTombstoneRetentionInvalid", err)
	}
	spoke := setupLWWPurgeDB(t, "store1")
	_, err := admin.PurgeTombstones(ctx, spoke, admin.PurgeTombstonesOptions{OlderThan: 24 * time.Hour, Confirm: true})
	if !errors.Is(err, admin.ErrTombstoneNotHub) {
		t.Fatalf("spoke purge err = %v, want ErrTombstoneNotHub", err)
	}
	if !strings.Contains(err.Error(), "hub") {
		t.Fatalf("spoke purge err = %q, want mention of hub", err)
	}

	// Shared helper sanity: no LWW table routes means a no-op dry run.
	empty := testutil.NewMigratedDB(t, "hub")
	res, err := admin.PurgeTombstones(ctx, empty, admin.PurgeTombstonesOptions{OlderThan: 24 * time.Hour})
	if err != nil || res.Scanned != 0 {
		t.Fatalf("empty hub purge = (%+v, %v), want no-op", res, err)
	}
}

func TestPurgeTombstones_RefusesNonApplyingRole(t *testing.T) {
	ctx := context.Background()
	pool := setupLWWPurgeDB(t, "hub")
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: now}
	oldDeleted := now.Add(-10 * 24 * time.Hour)

	lwwPurgeExec(t, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES ('hub', 'hub', 'active'), ('store1', 'store', 'active')`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', 'shared', 5)`)
	lwwInsertTombstone(t, ctx, pool, "c1", oldDeleted, oldDeleted, "store1")
	lwwSeedDeleteTxn(t, ctx, pool, 5, "c1", oldDeleted, oldDeleted, "store1")
	outboxBefore := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_outbox`)

	lwwPurgeExec(t, pool, `INSERT INTO hs_meta (key, value) VALUES ('applying_role', 'other_role')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
	_, err := admin.PurgeTombstones(ctx, pool, admin.PurgeTombstonesOptions{
		OlderThan: 7 * 24 * time.Hour, Confirm: true, By: "alice", Clock: clk,
	})
	if !errors.Is(err, admin.ErrNotApplyingRole) {
		t.Fatalf("PurgeTombstones err = %v, want ErrNotApplyingRole", err)
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM public.customer WHERE customer_id = 'c1'`); got != 1 {
		t.Fatalf("c1 deleted despite non-applying role")
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_outbox`); got != outboxBefore {
		t.Fatalf("hs_outbox count = %d, want %d", got, outboxBefore)
	}
}

func lwwPoolWithTZ(t *testing.T, base *pgxpool.Pool, tz string) *pgxpool.Pool {
	t.Helper()
	cfg := base.Config().Copy()
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = make(map[string]string)
	}
	cfg.ConnConfig.RuntimeParams["timezone"] = tz
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("new pool with timezone %s: %v", tz, err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func lwwSeedRawDeleteTxn(t *testing.T, ctx context.Context, pool *pgxpool.Pool, commitNo int64, tableName, pkJSON string, deletedAt, updatedAt time.Time, updatedBy string) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed tx: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', $1, true)`, strconv.FormatInt(commitNo, 10)); err != nil {
		t.Fatalf("set commit_no: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.rows_shared', '1', true)`); err != nil {
		t.Fatalf("set rows: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO hs_txn (channel) VALUES ('shared')`); err != nil {
		t.Fatalf("insert hs_txn: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
		VALUES ('shared', 'store1', $1, 'U',
		        $2::jsonb,
		        $2::jsonb || jsonb_build_object(
		            'updated_at', $3::timestamptz,
		            'updated_by', $4::text,
		            'deleted_at', $5::timestamptz))`,
		tableName, pkJSON, updatedAt, updatedBy, deletedAt); err != nil {
		t.Fatalf("insert hs_outbox: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed tx: %v", err)
	}
}

func setupLWWCustomTableDB(t *testing.T, tableName string, pkCols []string, ddl string) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	lwwPurgeExec(t, pool, ddl)
	lwwPurgeExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('shared')`)
	lwwPurgeExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ($1, 'shared', 'row', $2)`, tableName, pkCols)
	lwwPurgeExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww)
		VALUES ($1, 'store', 'hub', true),
		       ($1, 'store', 'store', true),
		       ($1, 'hub', 'store', true)`, tableName)
	if err := admin.NewCaptureInstaller(pool).Install(ctx, tableName); err != nil {
		t.Fatalf("install capture on %s: %v", tableName, err)
	}
	lwwPurgeExec(t, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES
		('hub', 'hub', 'active'), ('store1', 'store', 'active')`)
	return pool
}

func TestPurgeTombstones_NonCanonicalPK_Timestamptz(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: now}
	oldDeleted := now.Add(-10 * 24 * time.Hour)
	eventTS := time.Date(2026, 5, 22, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		name     string
		outboxPK string
		purgeTZ  string
	}{
		{
			name:     "outbox +07:00 purge UTC",
			outboxPK: `{"event_ts":"2026-05-22T19:00:00+07:00"}`,
			purgeTZ:  "UTC",
		},
		{
			name:     "outbox UTC purge Asia/Jakarta",
			outboxPK: `{"event_ts":"2026-05-22T12:00:00+00:00"}`,
			purgeTZ:  "Asia/Jakarta",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			pool := setupLWWCustomTableDB(t, "public.tz_event", []string{"event_ts"}, `
				CREATE TABLE public.tz_event (
					event_ts timestamptz PRIMARY KEY,
					name text NOT NULL,
					updated_at timestamptz NOT NULL,
					updated_by text NOT NULL,
					deleted_at timestamptz
				)`)
			tzPool := lwwPoolWithTZ(t, pool, tc.purgeTZ)

			err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
				if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, `INSERT INTO public.tz_event
					(event_ts, name, updated_at, updated_by, deleted_at)
					VALUES ($1, 'x', $2, 'store1', $2)`, eventTS, oldDeleted)
				return err
			})
			if err != nil {
				t.Fatalf("insert tombstone: %v", err)
			}

			lwwSeedRawDeleteTxn(t, ctx, pool, 5, "public.tz_event", tc.outboxPK, oldDeleted, oldDeleted, "store1")
			// Unrelated table rows with incompatible pk JSON shapes must not cause
			// jsonb_populate_record cast errors even when all other predicates match.
			lwwSeedRawDeleteTxn(t, ctx, pool, 6, "public.other", `{"id":"not-a-timestamp"}`, oldDeleted, oldDeleted, "store1")
			lwwSeedRawDeleteTxn(t, ctx, pool, 7, "public.other", `{"event_ts":"not-a-timestamp"}`, oldDeleted, oldDeleted, "store1")

			// Peer has not acked commit 5: must refuse with peer_unacked:store1.
			lwwPurgeExec(t, pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', 'shared', 4)`)
			res, err := admin.PurgeTombstones(ctx, tzPool, admin.PurgeTombstonesOptions{
				OlderThan: 7 * 24 * time.Hour, Confirm: true, By: "alice", Clock: clk,
			})
			if err != nil {
				t.Fatalf("PurgeTombstones (unacked): %v", err)
			}
			if res.Deleted != 0 || res.Refused != 1 || res.Refusals["peer_unacked:store1"] != 1 {
				t.Fatalf("unacked result = %+v, want deleted=0 refused=1 peer_unacked:store1", res)
			}
			if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM public.tz_event`); got != 1 {
				t.Fatalf("tz_event rows after unacked refusal = %d, want 1", got)
			}

			// Peer has acked commit 5: must find the deletion commit and purge.
			lwwPurgeExec(t, pool, `UPDATE hs_cursor SET acked_no = 5 WHERE peer = 'store1'`)
			res, err = admin.PurgeTombstones(ctx, tzPool, admin.PurgeTombstonesOptions{
				OlderThan: 7 * 24 * time.Hour, Confirm: true, By: "alice", Clock: clk,
			})
			if err != nil {
				t.Fatalf("PurgeTombstones (acked): %v", err)
			}
			if res.Deleted != 1 || res.Refused != 0 {
				t.Fatalf("acked result = %+v, want deleted=1 refused=0", res)
			}
			if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM public.tz_event`); got != 0 {
				t.Fatalf("tz_event rows after purge = %d, want 0", got)
			}
		})
	}
}

func TestPurgeTombstones_NonCanonicalPK_Numeric(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: now}
	oldDeleted := now.Add(-10 * 24 * time.Hour)

	pool := setupLWWCustomTableDB(t, "public.num_item", []string{"item_id"}, `
		CREATE TABLE public.num_item (
			item_id numeric PRIMARY KEY,
			name text NOT NULL,
			updated_at timestamptz NOT NULL,
			updated_by text NOT NULL,
			deleted_at timestamptz
		)`)
	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO public.num_item
			(item_id, name, updated_at, updated_by, deleted_at)
			VALUES (1.0, 'x', $1, 'store1', $1)`, oldDeleted)
		return err
	})
	if err != nil {
		t.Fatalf("insert tombstone: %v", err)
	}

	lwwSeedRawDeleteTxn(t, ctx, pool, 5, "public.num_item", `{"item_id":"1.00"}`, oldDeleted, oldDeleted, "store1")
	lwwSeedRawDeleteTxn(t, ctx, pool, 6, "public.other", `{"item_id":"not-a-number"}`, oldDeleted, oldDeleted, "store1")

	lwwPurgeExec(t, pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', 'shared', 4)`)
	res, err := admin.PurgeTombstones(ctx, pool, admin.PurgeTombstonesOptions{
		OlderThan: 7 * 24 * time.Hour, Confirm: true, By: "alice", Clock: clk,
	})
	if err != nil {
		t.Fatalf("PurgeTombstones (unacked): %v", err)
	}
	if res.Deleted != 0 || res.Refused != 1 || res.Refusals["peer_unacked:store1"] != 1 {
		t.Fatalf("unacked result = %+v, want deleted=0 refused=1 peer_unacked:store1", res)
	}

	lwwPurgeExec(t, pool, `UPDATE hs_cursor SET acked_no = 5 WHERE peer = 'store1'`)
	res, err = admin.PurgeTombstones(ctx, pool, admin.PurgeTombstonesOptions{
		OlderThan: 7 * 24 * time.Hour, Confirm: true, By: "alice", Clock: clk,
	})
	if err != nil {
		t.Fatalf("PurgeTombstones (acked): %v", err)
	}
	if res.Deleted != 1 || res.Refused != 0 {
		t.Fatalf("acked result = %+v, want deleted=1 refused=0", res)
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM public.num_item`); got != 0 {
		t.Fatalf("num_item rows after purge = %d, want 0", got)
	}
}

func TestPurgeTombstones_NonCanonicalPK_Composite(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: now}
	oldDeleted := now.Add(-10 * 24 * time.Hour)
	eventTS := time.Date(2026, 5, 22, 12, 0, 0, 0, time.UTC)

	pool := setupLWWCustomTableDB(t, "public.tenant_event", []string{"tenant_id", "event_ts"}, `
		CREATE TABLE public.tenant_event (
			tenant_id int NOT NULL,
			event_ts timestamptz NOT NULL,
			name text NOT NULL,
			updated_at timestamptz NOT NULL,
			updated_by text NOT NULL,
			deleted_at timestamptz,
			PRIMARY KEY (tenant_id, event_ts)
		)`)
	tzPool := lwwPoolWithTZ(t, pool, "UTC")

	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO public.tenant_event
			(tenant_id, event_ts, name, updated_at, updated_by, deleted_at)
			VALUES (10, $1, 'a', $2, 'store1', $2),
			       (20, $1, 'b', $2, 'store1', $2)`, eventTS, oldDeleted)
		return err
	})
	if err != nil {
		t.Fatalf("insert tombstones: %v", err)
	}

	lwwSeedRawDeleteTxn(t, ctx, pool, 5, "public.tenant_event", `{"tenant_id":10,"event_ts":"2026-05-22T19:00:00+07:00"}`, oldDeleted, oldDeleted, "store1")
	lwwSeedRawDeleteTxn(t, ctx, pool, 6, "public.tenant_event", `{"tenant_id":20,"event_ts":"2026-05-22T19:00:00+07:00"}`, oldDeleted, oldDeleted, "store1")
	lwwSeedRawDeleteTxn(t, ctx, pool, 7, "public.other", `{"tenant_id":"bad","event_ts":"not-a-timestamp"}`, oldDeleted, oldDeleted, "store1")

	lwwPurgeExec(t, pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', 'shared', 5)`)
	res, err := admin.PurgeTombstones(ctx, tzPool, admin.PurgeTombstonesOptions{
		OlderThan: 7 * 24 * time.Hour, Confirm: true, By: "alice", Clock: clk,
	})
	if err != nil {
		t.Fatalf("PurgeTombstones: %v", err)
	}
	if res.Deleted != 1 || res.Refused != 1 || res.Refusals["peer_unacked:store1"] != 1 {
		t.Fatalf("result = %+v, want deleted=1 refused=1 peer_unacked:store1", res)
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM public.tenant_event WHERE tenant_id = 10`); got != 0 {
		t.Fatalf("tenant 10 still present after purge")
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM public.tenant_event WHERE tenant_id = 20`); got != 1 {
		t.Fatalf("tenant 20 deleted despite unacked commit 6")
	}
}
