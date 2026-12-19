//go:build integration

package admin_test

import (
	"context"
	"errors"
	"fmt"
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

// conflictPoolWithStandardStringsOff reopens the test database through a new
// pool whose connections inherit standard_conforming_strings=off from a
// database-level default.
func conflictPoolWithStandardStringsOff(t *testing.T, base *pgxpool.Pool) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	var dbName string
	if err := base.QueryRow(ctx, `SELECT current_database()`).Scan(&dbName); err != nil {
		t.Fatalf("current_database: %v", err)
	}
	if _, err := base.Exec(ctx, `ALTER DATABASE `+pgx.Identifier{dbName}.Sanitize()+
		` SET standard_conforming_strings = 'off'`); err != nil {
		t.Fatalf("set database standard_conforming_strings: %v", err)
	}
	pool, err := db.NewPool(ctx, testutil.DSN(t, base), db.PoolOptions{})
	if err != nil {
		t.Fatalf("open off-default pool: %v", err)
	}
	t.Cleanup(pool.Close)
	var setting string
	if err := pool.QueryRow(ctx, `SHOW standard_conforming_strings`).Scan(&setting); err != nil {
		t.Fatalf("show standard_conforming_strings: %v", err)
	}
	if setting != "off" {
		t.Fatalf("standard_conforming_strings = %q, want off on new pool", setting)
	}
	return pool
}

// TestConflicts_AcceptReducedPrecisionUpdatedAt: updated_at columns with a
// reduced timestamp precision store only milliseconds or seconds. Stamping
// +1 microsecond rounds back to the old stored version, so the version guard
// rejected the accepted row with "no row changed". The fresh stamp must add
// one unit of the column's stored precision so it is strictly greater after
// storage on every node.
func TestConflicts_AcceptReducedPrecisionUpdatedAt(t *testing.T) {
	cases := []struct {
		name      string
		precision int
		current   time.Time
		now       time.Time
		wantFresh time.Time
	}{
		{
			name:      "milliseconds",
			precision: 3,
			current:   time.Date(2026, 6, 2, 0, 0, 0, 123000000, time.UTC),
			now:       time.Date(2026, 6, 2, 0, 0, 0, 123000000, time.UTC),
			wantFresh: time.Date(2026, 6, 2, 0, 0, 0, 124000000, time.UTC),
		},
		{
			name:      "milliseconds with sub-millisecond clock",
			precision: 3,
			current:   time.Date(2026, 6, 2, 0, 0, 0, 123000000, time.UTC),
			now:       time.Date(2026, 6, 2, 0, 0, 0, 123400000, time.UTC),
			wantFresh: time.Date(2026, 6, 2, 0, 0, 0, 124000000, time.UTC),
		},
		{
			name:      "seconds",
			precision: 0,
			current:   time.Date(2026, 6, 2, 0, 0, 0, 0, time.UTC),
			now:       time.Date(2026, 6, 2, 0, 0, 0, 0, time.UTC),
			wantFresh: time.Date(2026, 6, 2, 0, 0, 1, 0, time.UTC),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			pool := setupConflictDB(t)
			lwwPurgeExec(t, pool, fmt.Sprintf(
				`ALTER TABLE public.customer ALTER COLUMN updated_at TYPE timestamptz(%d)`, tc.precision))
			err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
				if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, `INSERT INTO public.customer (customer_id, name, updated_at, updated_by)
					VALUES ('c1', 'local', $1, 'hub')`, tc.current)
				return err
			})
			if err != nil {
				t.Fatalf("seed local row: %v", err)
			}
			id := seedConflict(t, pool, "local_won", "incoming")
			if err := admin.AcceptConflict(ctx, pool, id, "alice", &clock.Fake{T: tc.now}); err != nil {
				t.Fatalf("AcceptConflict: %v", err)
			}
			wantFresh := tc.wantFresh
			var name string
			var updatedAt time.Time
			if err := pool.QueryRow(ctx, `SELECT name, updated_at FROM public.customer WHERE customer_id = 'c1'`).
				Scan(&name, &updatedAt); err != nil {
				t.Fatalf("read accepted row: %v", err)
			}
			if name != "incoming" || !updatedAt.Equal(wantFresh) {
				t.Fatalf("accepted row = (%q, %s), want (incoming, %s)",
					name, updatedAt.Format(time.RFC3339Nano), wantFresh.Format(time.RFC3339Nano))
			}
			var outboxAt time.Time
			if err := pool.QueryRow(ctx, `SELECT (row_data->>'updated_at')::timestamptz
				FROM hs_outbox WHERE table_name = 'public.customer'`).Scan(&outboxAt); err != nil {
				t.Fatalf("read accepted outbox row: %v", err)
			}
			if !outboxAt.Equal(wantFresh) {
				t.Fatalf("accepted outbox updated_at = %s, want %s",
					outboxAt.Format(time.RFC3339Nano), wantFresh.Format(time.RFC3339Nano))
			}
		})
	}
}

// TestConflicts_AcceptRetryCapWhenConflictRowHidden: if the row the upsert
// conflicts with can never be read by the current-row SELECT FOR UPDATE (for
// example a mismatched conflict-log primary key or a row-level security
// policy), the retry loop must stop after a bounded number of attempts with a
// clear error instead of spinning until the context is cancelled.
func TestConflicts_AcceptRetryCapWhenConflictRowHidden(t *testing.T) {
	ctx := context.Background()
	pool := setupConflictDB(t)
	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO public.customer (customer_id, name, updated_at, updated_by)
			VALUES ('c1', 'existing', '2030-01-01T00:00:00Z', 'hub')`)
		return err
	})
	if err != nil {
		t.Fatalf("seed existing row: %v", err)
	}
	local := `{"customer_id":"c1","name":"local","updated_at":"2026-06-02T00:00:00Z","updated_by":"hub"}`
	incoming := `{"customer_id":"c1","name":"incoming","updated_at":"2026-06-01T00:00:00Z","updated_by":"store1"}`
	var id int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO hs_conflict_log (table_name, pk, origin, decision, local_row, incoming)
		VALUES ('public.customer', '{"customer_id":"ghost"}'::jsonb, 'store1', 'local_won',
		        $1::jsonb, $2::jsonb)
		RETURNING id`, local, incoming).Scan(&id); err != nil {
		t.Fatalf("insert conflict with hidden pk: %v", err)
	}

	shortCtx, cancel := context.WithTimeout(ctx, 700*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = admin.AcceptConflict(shortCtx, pool, id, "alice",
		&clock.Fake{T: time.Date(2026, 6, 3, 0, 0, 0, 0, time.UTC)})
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("AcceptConflict succeeded despite hidden conflicting row")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("AcceptConflict spun until context deadline (%s) without a retry cap: %v", elapsed, err)
	}
	if !strings.Contains(err.Error(), "attempts") {
		t.Fatalf("AcceptConflict error = %v, want a clear bounded-attempts error", err)
	}
	if got := lwwPurgeCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'public.customer'`); got != 0 {
		t.Fatalf("outbox rows after failed accept = %d, want 0", got)
	}
}

// TestConflicts_AcceptStandardStringsOffBackslashColumn: a legal quoted
// primary-key identifier ending in a backslash must survive an admin session
// or database defaulting standard_conforming_strings to off; generated
// PKColExpr/FidelityColExpr literals used to parse the trailing backslash as
// an escape and fail with a SQL syntax error.
func TestConflicts_AcceptStandardStringsOffBackslashColumn(t *testing.T) {
	ctx := context.Background()
	base := testutil.NewMigratedDB(t, "hub")
	lwwPurgeExec(t, base, `CREATE TABLE public.cust_bs (
		"k\" text PRIMARY KEY,
		name text NOT NULL,
		updated_at timestamptz NOT NULL,
		updated_by text NOT NULL,
		deleted_at timestamptz
	)`)
	lwwPurgeExec(t, base, `INSERT INTO hs_channel (channel) VALUES ('shared')`)
	if _, err := base.Exec(ctx, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.cust_bs', 'shared', 'row', ARRAY[$1::text])`, `k\`); err != nil {
		t.Fatalf("insert hs_table: %v", err)
	}
	lwwPurgeExec(t, base, `INSERT INTO hs_route (table_name, from_group, to_group, lww) VALUES
		('public.cust_bs', 'store', 'hub', true),
		('public.cust_bs', 'hub', 'store', true)`)
	if _, err := base.Exec(ctx, `INSERT INTO public.cust_bs ("k\", name, updated_at, updated_by)
		VALUES ($1, 'local', '2026-06-02T00:00:00Z', 'hub')`, `v1`); err != nil {
		t.Fatalf("seed local row: %v", err)
	}
	pk := `{"k\\":"v1"}`
	local := `{"k\\":"v1","name":"local","updated_at":"2026-06-02T00:00:00Z","updated_by":"hub","deleted_at":null}`
	incoming := `{"k\\":"v1","name":"incoming","updated_at":"2026-06-01T00:00:00Z","updated_by":"store1","deleted_at":null}`
	var id int64
	if err := base.QueryRow(ctx, `
		INSERT INTO hs_conflict_log (table_name, pk, origin, decision, local_row, incoming)
		VALUES ('public.cust_bs', $1::jsonb, 'store1', 'local_won', $2::jsonb, $3::jsonb)
		RETURNING id`, pk, local, incoming).Scan(&id); err != nil {
		t.Fatalf("insert conflict: %v", err)
	}

	pool := conflictPoolWithStandardStringsOff(t, base)
	if err := admin.AcceptConflict(ctx, pool, id, "alice",
		&clock.Fake{T: time.Date(2026, 6, 3, 0, 0, 0, 0, time.UTC)}); err != nil {
		t.Fatalf("AcceptConflict with standard_conforming_strings=off: %v", err)
	}
	var name string
	if err := base.QueryRow(ctx, `SELECT name FROM public.cust_bs WHERE "k\" = $1`, `v1`).Scan(&name); err != nil {
		t.Fatalf("read accepted row: %v", err)
	}
	if name != "incoming" {
		t.Fatalf("accepted row name = %q, want incoming", name)
	}
	if got := lwwPurgeCount(t, base, `SELECT count(*) FROM hs_outbox WHERE table_name = 'public.cust_bs'`); got != 1 {
		t.Fatalf("outbox rows after accept = %d, want 1", got)
	}
}
