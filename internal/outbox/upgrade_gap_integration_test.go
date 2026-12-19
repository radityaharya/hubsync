//go:build integration

package outbox_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/db"
	"hubsync/internal/outbox"
	"hubsync/internal/testutil"
)

// TestUpgrade_FromSchema7_SeedsPurgeWatermarkFromCursors migrates a database
// to schema 7 (the release before the lifecycle, ownership, capture and LWW
// hardening), creates two days of outbox history and peer cursors, purges the
// older day the way the previous janitor did (no purge_watermark keys), then
// migrates to the newest schema. Migration 00015 seeds the channel watermark
// from the highest existing cursor capped at global oldest retained - 1, so
// peers below that high-water mark are caught as behind purged history while
// the caught-up peer continues. A fresh peer with no cursor also needs a load
// once a channel watermark above zero exists. A later exact purge watermark
// above a cursor is still caught.
func TestUpgrade_FromSchema7_SeedsPurgeWatermarkFromCursors(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewDB(t)
	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up: %v", err)
	}
	for v, err := db.MigrationVersion(ctx, pool); v > 7; v, err = db.MigrationVersion(ctx, pool) {
		if err != nil {
			t.Fatalf("MigrationVersion: %v", err)
		}
		if err := db.Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("migrate down from %d: %v", v, err)
		}
	}
	if v, err := db.MigrationVersion(ctx, pool); err != nil || v != 7 {
		t.Fatalf("schema version = %d, %v; want 7", v, err)
	}

	old := time.Now().UTC().AddDate(0, 0, -10).Truncate(24 * time.Hour)
	newer := time.Now().UTC().AddDate(0, 0, -9).Truncate(24 * time.Hour)
	for _, d := range []time.Time{old, newer} {
		mustExec(t, ctx, pool, `SELECT hs_ensure_partitions($1::date, 1)`, d)
	}
	// Schema-7 hs_node has no owner_id column; insert the columns that exist then.
	mustExec(t, ctx, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES
		('hub', 'hub', 'active'),
		('behind', 'store', 'active'),
		('caught_up', 'store', 'active'),
		('paused_behind', 'store', 'disabled'),
		('fresh', 'store', 'active')`)
	seedDayTxn(t, ctx, pool, old, testChannel, 1)
	seedDayTxn(t, ctx, pool, old, testChannel, 2)
	seedDayTxn(t, ctx, pool, newer, testChannel, 3)
	seedDayTxn(t, ctx, pool, newer, testChannel, 4)
	mustExec(t, ctx, pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES
		('behind', $1, 0),
		('caught_up', $1, 2),
		('paused_behind', $1, 1)`, testChannel)

	// The previous janitor dropped the old day without recording a watermark
	// (and, for paused_behind, while it was disabled: the bug being fixed).
	suffix := old.Format("20060102")
	mustExec(t, ctx, pool, fmt.Sprintf(`ALTER TABLE hs_outbox DETACH PARTITION hs_outbox_%s`, suffix))
	mustExec(t, ctx, pool, fmt.Sprintf(`DROP TABLE hs_outbox_%s`, suffix))
	mustExec(t, ctx, pool, fmt.Sprintf(`ALTER TABLE hs_txn DETACH PARTITION hs_txn_%s`, suffix))
	mustExec(t, ctx, pool, fmt.Sprintf(`DROP TABLE hs_txn_%s`, suffix))

	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up to head: %v", err)
	}
	if v, err := db.MigrationVersion(ctx, pool); err != nil || v != 17 {
		t.Fatalf("schema version after upgrade = %d, %v; want 17", v, err)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT value FROM hs_meta WHERE key = 'purge_watermark'`); got != "1" {
		t.Fatalf("purge_watermark sentinel after upgrade = %q, want 1", got)
	}
	// Highest cursor is caught_up's 2, capped at global oldest retained 3 - 1;
	// behind (0), paused_behind (1) and a peer with no cursor are below it.
	if got := mustQueryString(t, ctx, pool, `SELECT value FROM hs_meta WHERE key = 'purge_watermark:' || $1`, testChannel); got != "2" {
		t.Fatalf("seeded purge_watermark:%s = %q, want 2", testChannel, got)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT owner_id FROM hs_node WHERE node_id = 'behind'`); got != "behind" {
		t.Fatalf("owner_id backfilled by 00008 = %q, want node_id", got)
	}

	c := outbox.New(outbox.Options{Pool: pool})
	for _, tc := range []struct {
		peer    string
		wantGap bool
		from    int64
	}{
		{peer: "behind", wantGap: true},
		{peer: "paused_behind", wantGap: true},
		{peer: "caught_up", from: 2},
		{peer: "fresh", wantGap: true},
	} {
		t.Run(tc.peer, func(t *testing.T) {
			if tc.peer == "paused_behind" {
				// A paused node is checked when it resumes; resume makes it active.
				mustExec(t, ctx, pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, tc.peer)
			}
			b, err := c.Next(ctx, tc.peer, testChannel)
			if tc.wantGap {
				if b != nil || !errors.Is(err, outbox.ErrDeliveryGap) {
					t.Fatalf("Next = (%+v, %v), want ErrDeliveryGap", b, err)
				}
				if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_node WHERE node_id = $1`, tc.peer); got != "needs_load" {
					t.Fatalf("status after gap = %q, want needs_load", got)
				}
				return
			}
			if err != nil || b == nil {
				t.Fatalf("Next = (%+v, %v), want a batch", b, err)
			}
			if b.FromNo != tc.from || b.ToNo != 4 {
				t.Fatalf("batch range = (%d,%d], want (%d,4]", b.FromNo, b.ToNo, tc.from)
			}
		})
	}

	// A purge after the upgrade records an exact watermark; cursors below it
	// are then refused even though caught_up already has an open batch.
	mustExec(t, ctx, pool, `UPDATE hs_meta SET value = '3' WHERE key = 'purge_watermark:' || $1`, testChannel)
	for _, peer := range []string{"behind", "paused_behind", "caught_up", "fresh"} {
		b, err := c.Next(ctx, peer, testChannel)
		if b != nil || !errors.Is(err, outbox.ErrDeliveryGap) {
			t.Fatalf("%s Next after later watermark = (%+v, %v), want ErrDeliveryGap", peer, b, err)
		}
		if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_node WHERE node_id = $1`, peer); got != "needs_load" {
			t.Fatalf("%s status after gap = %q, want needs_load", peer, got)
		}
	}
}

// seedDayTxn inserts one visible hs_txn row on day with a chosen commit_no.
func seedDayTxn(t *testing.T, ctx context.Context, pool *pgxpool.Pool, day time.Time, channel string, commitNo int64) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed txn: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', $1, true)`, strconv.FormatInt(commitNo, 10)); err != nil {
		t.Fatalf("set commit_no: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.rows_' || $1, '1', true)`, channel); err != nil {
		t.Fatalf("set rows: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO hs_txn (channel, day) VALUES ($1, $2::date)`, channel, day); err != nil {
		t.Fatalf("insert hs_txn: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed txn: %v", err)
	}
}

// TestUpgrade_PurgeWatermarkSeedAvoidsInterleavedFalseGap reproduces the
// caught-up upgrade false positive without watermark rows. A legacy janitor
// dropped day1 holding channel A commits 1-5 without a watermark; the spoke
// acked A through 5. Day2 retains channel B commits 6-9 and channel A commit
// 10. After upgrading, migration 00015 seeds purge_watermark:A from the
// cursor so A is not marked behind purged history just because B kept lower
// commit numbers; pre-fix the per-channel fallback saw 5+1 < 10 and forced a
// reload.
func TestUpgrade_PurgeWatermarkSeedAvoidsInterleavedFalseGap(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewDB(t)
	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up: %v", err)
	}
	for v, err := db.MigrationVersion(ctx, pool); v > 14; v, err = db.MigrationVersion(ctx, pool) {
		if err != nil {
			t.Fatalf("MigrationVersion: %v", err)
		}
		if err := db.Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("migrate down from %d: %v", v, err)
		}
	}
	if v, err := db.MigrationVersion(ctx, pool); err != nil || v != 14 {
		t.Fatalf("schema version = %d, %v; want 14", v, err)
	}

	old := time.Now().UTC().AddDate(0, 0, -10).Truncate(24 * time.Hour)
	newer := old.AddDate(0, 0, 1)
	for _, d := range []time.Time{old, newer} {
		mustExec(t, ctx, pool, `SELECT hs_ensure_partitions($1::date, 1)`, d)
	}
	mustExec(t, ctx, pool, `INSERT INTO hs_node (node_id, node_group, status)
		VALUES ('store1', 'store', 'active')`)
	for _, no := range []int64{1, 2, 3, 4, 5} {
		seedDayTxn(t, ctx, pool, old, "trading", no)
	}
	for _, no := range []int64{6, 7, 8, 9} {
		seedDayTxn(t, ctx, pool, newer, "catalog", no)
	}
	seedDayTxn(t, ctx, pool, newer, "trading", 10)
	mustExec(t, ctx, pool, `INSERT INTO hs_cursor (peer, channel, acked_no)
		VALUES ('store1', 'trading', 5)`)

	// The old janitor dropped day1 without recording a watermark.
	suffix := old.Format("20060102")
	for _, table := range []string{"hs_outbox", "hs_txn"} {
		name := table + "_" + suffix
		mustExec(t, ctx, pool, fmt.Sprintf(`ALTER TABLE %s DETACH PARTITION %s`, table, name))
		mustExec(t, ctx, pool, fmt.Sprintf(`DROP TABLE %s`, name))
	}

	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate up to head: %v", err)
	}

	c := outbox.New(outbox.Options{Pool: pool})
	b, err := c.Next(ctx, "store1", "trading")
	if err != nil || b == nil {
		t.Fatalf("Next = (%+v, %v), want batch (5,10]", b, err)
	}
	if b.FromNo != 5 || b.ToNo != 10 {
		t.Fatalf("batch range = (%d,%d], want (5,10]", b.FromNo, b.ToNo)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT status FROM hs_node WHERE node_id = 'store1'`); got != "active" {
		t.Fatalf("node status = %q, want active", got)
	}
	if v, err := db.MigrationVersion(ctx, pool); err != nil || v != 17 {
		t.Fatalf("schema version after upgrade = %d, %v; want 17", v, err)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT value FROM hs_meta WHERE key = 'purge_watermark'`); got != "1" {
		t.Fatalf("purge_watermark sentinel = %q, want 1", got)
	}
	if got := mustQueryString(t, ctx, pool, `SELECT value FROM hs_meta WHERE key = 'purge_watermark:' || $1`, "trading"); got != "5" {
		t.Fatalf("seeded purge_watermark:trading = %q, want 5", got)
	}
}
