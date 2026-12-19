//go:build integration

package admin_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/testutil"
)

func lwwPurgePoolWithTZ(t *testing.T, base *pgxpool.Pool, timezone string) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(testutil.DSN(t, base))
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.ConnConfig.RuntimeParams["TimeZone"] = timezone
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("open %s pool: %v", timezone, err)
	}
	t.Cleanup(pool.Close)
	if err := pool.Ping(context.Background()); err != nil {
		t.Fatalf("ping %s pool: %v", timezone, err)
	}
	return pool
}

// TestPurgeTombstones_TimeZoneIndependentPKProof: the tombstone candidate pk
// is rendered with jsonb_build_object in the admin session TimeZone while the
// retained outbox pk was rendered when the row was captured (possibly another
// TimeZone or offset). The deletion-commit proof must compare the decoded
// primary-key values, not the jsonb text, or a provable timestamptz key is
// falsely refused as delete_commit_not_retained.
func TestPurgeTombstones_TimeZoneIndependentPKProof(t *testing.T) {
	cases := []struct {
		name      string
		captureTZ string
		adminTZ   string
	}{
		{name: "outbox UTC admin Jakarta", captureTZ: "UTC", adminTZ: "Asia/Jakarta"},
		{name: "outbox Jakarta admin UTC", captureTZ: "Asia/Jakarta", adminTZ: "UTC"},
		{name: "outbox New York admin Tokyo", captureTZ: "America/New_York", adminTZ: "Asia/Tokyo"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			base := testutil.NewMigratedDB(t, "hub")
			// The deleted_at instant crosses the UTC date boundary in the
			// compared zones, so a text/JSON pk comparison always differs.
			deletedAt := time.Date(2026, 4, 30, 20, 15, 30, 123456000, time.UTC)
			lwwPurgeExec(t, base, `CREATE TABLE public.event_tz (
				at timestamptz NOT NULL,
				code text NOT NULL,
				name text NOT NULL,
				updated_at timestamptz NOT NULL,
				updated_by text NOT NULL,
				deleted_at timestamptz,
				PRIMARY KEY (at, code)
			)`)
			lwwPurgeExec(t, base, `INSERT INTO hs_channel (channel) VALUES ('shared')`)
			lwwPurgeExec(t, base, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
				VALUES ('public.event_tz', 'shared', 'row', ARRAY['at', 'code'])`)
			lwwPurgeExec(t, base, `INSERT INTO hs_route (table_name, from_group, to_group, lww) VALUES
				('public.event_tz', 'store', 'hub', true),
				('public.event_tz', 'store', 'store', true),
				('public.event_tz', 'hub', 'store', true)`)
			// Two tombstones: one has a retained deletion commit, the other
			// genuinely has no outbox proof and must still be refused.
			lwwPurgeExec(t, base, `INSERT INTO public.event_tz
				VALUES ($1, 'c1', 'x', $1, 'store1', $1), ($1, 'c2', 'y', $1, 'store1', $1)`,
				deletedAt)

			tx, err := base.Begin(ctx)
			if err != nil {
				t.Fatalf("begin seed: %v", err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			if _, err := tx.Exec(ctx, `SELECT set_config('TimeZone', $1, true)`, tc.captureTZ); err != nil {
				t.Fatalf("set seed TimeZone: %v", err)
			}
			if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', '5', true)`); err != nil {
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
				VALUES ('shared', 'store1', 'public.event_tz', 'U',
				        jsonb_build_object('at', $1::timestamptz, 'code', 'c1'),
				        jsonb_build_object('at', $1::timestamptz, 'code', 'c1', 'name', 'x',
				                           'updated_at', $1::timestamptz,
				                           'updated_by', 'store1',
				                           'deleted_at', $1::timestamptz))`, deletedAt); err != nil {
				t.Fatalf("insert hs_outbox: %v", err)
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("commit seed: %v", err)
			}

			adminPool := lwwPurgePoolWithTZ(t, base, tc.adminTZ)
			now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
			opts := admin.PurgeTombstonesOptions{
				OlderThan: 7 * 24 * time.Hour,
				By:        "alice",
				Clock:     &clock.Fake{T: now},
			}

			res, err := admin.PurgeTombstones(ctx, adminPool, opts)
			if err != nil {
				t.Fatalf("dry-run PurgeTombstones: %v", err)
			}
			if res.Scanned != 2 || res.WouldDelete != 1 || res.Deleted != 0 ||
				res.Refused != 1 || res.Refusals["delete_commit_not_retained"] != 1 {
				t.Fatalf("dry-run result = %+v refusals=%v, want scanned=2 would=1 deleted=0 refused=1 delete_commit_not_retained",
					res, res.Refusals)
			}

			opts.Confirm = true
			res, err = admin.PurgeTombstones(ctx, adminPool, opts)
			if err != nil {
				t.Fatalf("confirm PurgeTombstones: %v", err)
			}
			if res.Scanned != 2 || res.WouldDelete != 1 || res.Deleted != 1 ||
				res.Refused != 1 || res.Refusals["delete_commit_not_retained"] != 1 {
				t.Fatalf("confirm result = %+v refusals=%v, want scanned=2 would=1 deleted=1 refused=1 delete_commit_not_retained",
					res, res.Refusals)
			}
			if got := lwwPurgeCount(t, base, `SELECT count(*) FROM public.event_tz WHERE code = 'c1'`); got != 0 {
				t.Fatalf("provable tombstone c1 rows = %d, want deleted", got)
			}
			if got := lwwPurgeCount(t, base, `SELECT count(*) FROM public.event_tz WHERE code = 'c2'`); got != 1 {
				t.Fatalf("unprovable tombstone c2 rows = %d, want still present", got)
			}
		})
	}
}

// TestPurgeTombstones_QuotedPKColumnIndependentOfStringMode: the decoded-pk
// proof embeds column names as SQL string literals, so a legal primary-key
// identifier containing a backslash must survive an admin session or role
// defaulting standard_conforming_strings to off.
func TestPurgeTombstones_QuotedPKColumnIndependentOfStringMode(t *testing.T) {
	ctx := context.Background()
	base := testutil.NewMigratedDB(t, "hub")
	deletedAt := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	lwwPurgeExec(t, base, `CREATE TABLE public.odd_pk (
		"k\id" text PRIMARY KEY,
		name text NOT NULL,
		updated_at timestamptz NOT NULL,
		updated_by text NOT NULL,
		deleted_at timestamptz
	)`)
	lwwPurgeExec(t, base, `INSERT INTO hs_channel (channel) VALUES ('shared')`)
	lwwPurgeExec(t, base, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.odd_pk', 'shared', 'row', ARRAY['k\id'])`)
	lwwPurgeExec(t, base, `INSERT INTO hs_route (table_name, from_group, to_group, lww) VALUES
		('public.odd_pk', 'store', 'hub', true),
		('public.odd_pk', 'hub', 'store', true)`)
	lwwPurgeExec(t, base, `INSERT INTO public.odd_pk VALUES ('v1', 'x', $1, 'store1', $1)`, deletedAt)
	tx, err := base.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', '3', true)`); err != nil {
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
		VALUES ('shared', 'store1', 'public.odd_pk', 'U',
		        jsonb_build_object($1::text, 'v1'),
		        jsonb_build_object($1::text, 'v1', 'name', 'x',
		                           'updated_at', $2::timestamptz,
		                           'updated_by', 'store1',
		                           'deleted_at', $2::timestamptz))`, `k\id`, deletedAt); err != nil {
		t.Fatalf("insert hs_outbox: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed: %v", err)
	}

	cfg, err := pgxpool.ParseConfig(testutil.DSN(t, base))
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.ConnConfig.RuntimeParams["standard_conforming_strings"] = "off"
	adminPool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("open off-mode pool: %v", err)
	}
	defer adminPool.Close()

	res, err := admin.PurgeTombstones(ctx, adminPool, admin.PurgeTombstonesOptions{
		OlderThan: 7 * 24 * time.Hour, Confirm: true, By: "alice",
		Clock: &clock.Fake{T: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)},
	})
	if err != nil {
		t.Fatalf("PurgeTombstones: %v", err)
	}
	if res.Scanned != 1 || res.WouldDelete != 1 || res.Deleted != 1 || res.Refused != 0 {
		t.Fatalf("result = %+v refusals=%v, want scanned=1 would=1 deleted=1 refused=0", res, res.Refusals)
	}
	if got := lwwPurgeCount(t, base, `SELECT count(*) FROM public.odd_pk`); got != 0 {
		t.Fatalf("rows after purge = %d, want 0", got)
	}
}
