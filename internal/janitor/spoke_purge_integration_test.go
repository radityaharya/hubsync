//go:build integration

package janitor_test

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/janitor"
	"hubsync/internal/testutil"
)

// spokeSeedDay seeds an old day with hs_txn rows commit_no 1..n and matching
// hs_outbox rows, with the commit-ticket trigger disabled for the seed.
func spokeSeedDay(t *testing.T, ctx context.Context, pool *pgxpool.Pool, day time.Time, channel string, n int) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin spoke seed: %v", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, `ALTER TABLE hs_txn DISABLE TRIGGER hs_commit_ticket`); err != nil {
		t.Fatalf("disable commit ticket: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_txn (day, txid, channel, commit_no, row_count)
		SELECT $1::date, (910000000 + g)::text::xid8, $2, g, 1
		FROM generate_series(1, $3::int) g`, day, channel, n); err != nil {
		t.Fatalf("seed hs_txn: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_outbox (day, txid, channel, origin, table_name, op, pk, row_data)
		SELECT $1::date, (910000000 + g)::text::xid8, $2, 'store1', 'public.items', 'I',
		       jsonb_build_object('id', g), jsonb_build_object('id', g, 'v', g)
		FROM generate_series(1, $3::int) g`, day, channel, n); err != nil {
		t.Fatalf("seed hs_outbox: %v", err)
	}
	if _, err := tx.Exec(ctx, `ALTER TABLE hs_txn ENABLE ALWAYS TRIGGER hs_commit_ticket`); err != nil {
		t.Fatalf("enable commit ticket: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit spoke seed: %v", err)
	}
}

func TestPurge_SpokeKeepsUnackedPartitionsForHub(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")
	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}

	oldSeen := base.AddDate(0, 0, -30)
	purgeAddPeer(t, ctx, pool, "store1", "store", "active", &oldSeen)

	j, err := janitor.New(janitor.Options{
		Pool:      pool,
		Clock:     fake,
		Logger:    discardLogger(),
		DaysAhead: 3,
	})
	if err != nil {
		t.Fatalf("janitor.New: %v", err)
	}

	day := base.AddDate(0, 0, -2)
	purgeEnsureDay(t, ctx, pool, day)
	spokeSeedDay(t, ctx, pool, day, "trading", 5)

	// A spoke's own row must never be marked offline by its janitor.
	nodes, err := j.MarkOfflineNodes(ctx)
	if err != nil {
		t.Fatalf("MarkOfflineNodes on spoke: %v", err)
	}
	if len(nodes) != 0 {
		t.Fatalf("MarkOfflineNodes on spoke = %v, want none", nodes)
	}
	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM hs_node WHERE node_id = 'store1'`).Scan(&status); err != nil {
		t.Fatalf("query store1 status: %v", err)
	}
	if status != "active" {
		t.Fatalf("store1 status = %q, want active", status)
	}

	// No cursor row for peer 'hub': the day must be retained.
	dropped, retained, err := j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions with no hub cursor: %v", err)
	}
	if contains(dropped, dayKey(day)) {
		t.Fatalf("spoke dropped day %s without a hub cursor", dayKey(day))
	}
	if got := retained[dayKey(day)]; got != "unacked:trading:hub" {
		t.Fatalf("Retained[%s] = %q, want unacked:trading:hub", dayKey(day), got)
	}
	if n := purgeParentRows(t, ctx, pool, "hs_outbox", day); n != 5 {
		t.Fatalf("hs_outbox rows for %s = %d, want 5", dayKey(day), n)
	}

	// Cursor acked_no 3 is below commit_no 5: still retained.
	purgeSetCursor(t, ctx, pool, "hub", "trading", 3)
	dropped, retained, err = j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions with acked_no 3: %v", err)
	}
	if contains(dropped, dayKey(day)) {
		t.Fatalf("spoke dropped day %s with hub acked_no 3 < 5", dayKey(day))
	}
	if got := retained[dayKey(day)]; got != "unacked:trading:hub" {
		t.Fatalf("Retained[%s] = %q, want unacked:trading:hub", dayKey(day), got)
	}
	for _, tbl := range []string{"hs_txn", "hs_outbox"} {
		if !relationExists(t, pool, partName(tbl, day)) {
			t.Errorf("partition %s missing while unacked", partName(tbl, day))
		}
	}

	// Cursor acked_no 5 covers every row: the day is dropped.
	purgeSetCursor(t, ctx, pool, "hub", "trading", 5)
	dropped, retained, err = j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions with acked_no 5: %v", err)
	}
	if !contains(dropped, dayKey(day)) {
		t.Fatalf("spoke did not drop day %s with hub acked_no 5; retained=%q", dayKey(day), retained[dayKey(day)])
	}
	for _, tbl := range []string{"hs_txn", "hs_outbox"} {
		if relationExists(t, pool, partName(tbl, day)) {
			t.Errorf("partition %s still exists after drop", partName(tbl, day))
		}
	}
}

func TestPurge_UnknownLocalGroupRetainsEverything(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")
	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}

	oldSeen := base.AddDate(0, 0, -30)
	purgeAddPeer(t, ctx, pool, "store-other", "store", "active", &oldSeen)

	logh := &concLogHandler{}
	j, err := janitor.New(janitor.Options{
		Pool:      pool,
		Clock:     fake,
		Logger:    slog.New(logh),
		DaysAhead: 3,
	})
	if err != nil {
		t.Fatalf("janitor.New: %v", err)
	}

	day := base.AddDate(0, 0, -2)
	purgeEnsureDay(t, ctx, pool, day)
	spokeSeedDay(t, ctx, pool, day, "trading", 5)

	dropped, retained, err := j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions with unknown local group: %v", err)
	}
	if len(dropped) != 0 {
		t.Fatalf("Dropped = %v, want none when local group is unknown", dropped)
	}
	if got := retained[dayKey(day)]; got != "unknown_local_group" {
		t.Fatalf("Retained[%s] = %q, want unknown_local_group", dayKey(day), got)
	}
	for _, tbl := range []string{"hs_txn", "hs_outbox"} {
		if !relationExists(t, pool, partName(tbl, day)) {
			t.Errorf("partition %s dropped when local group is unknown", partName(tbl, day))
		}
	}
	if n := purgeParentRows(t, ctx, pool, "hs_outbox", day); n != 5 {
		t.Fatalf("hs_outbox rows for %s = %d, want 5", dayKey(day), n)
	}

	foundWarn := false
	for _, e := range logh.snapshot() {
		if e.level == slog.LevelWarn && strings.Contains(strings.ToLower(e.msg), "unknown") {
			foundWarn = true
			break
		}
	}
	if !foundWarn {
		t.Errorf("no WARN log for unknown local group; entries=%+v", logh.snapshot())
	}

	// Offline marking must not touch node rows when the local group is unknown.
	nodes, err := j.MarkOfflineNodes(ctx)
	if err != nil {
		t.Fatalf("MarkOfflineNodes with unknown local group: %v", err)
	}
	if len(nodes) != 0 {
		t.Fatalf("MarkOfflineNodes with unknown local group = %v, want none", nodes)
	}
	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM hs_node WHERE node_id = 'store-other'`).Scan(&status); err != nil {
		t.Fatalf("query store-other status: %v", err)
	}
	if status != "active" {
		t.Fatalf("store-other status = %q, want active", status)
	}
}
