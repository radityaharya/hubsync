//go:build integration

package janitor_test

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/janitor"
	"hubsync/internal/testutil"
)

func TestPurge_DisabledAndBlockedNodesHoldFloorAndMarkOffline(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
	j := newJanitor(t, pool, fake, 3)

	day := base.AddDate(0, 0, -2)
	purgeEnsureDay(t, ctx, pool, day)
	purgeSeedDay(t, ctx, pool, day, "trading", 10, 1)

	recent := base
	purgeAddPeer(t, ctx, pool, "store-disabled", "store", "disabled", &recent)
	purgeAddPeer(t, ctx, pool, "store-blocked", "store", "blocked", &recent)
	purgeAddPeer(t, ctx, pool, "store-active", "store", "active", &recent)
	purgeSetCursor(t, ctx, pool, "store-disabled", "trading", 5)
	purgeSetCursor(t, ctx, pool, "store-blocked", "trading", 7)
	purgeSetCursor(t, ctx, pool, "store-active", "trading", 10)

	dropped, retained, err := j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions: %v", err)
	}
	if contains(dropped, dayKey(day)) {
		t.Fatalf("day %s dropped despite disabled peer cursor 5", dayKey(day))
	}
	if got := retained[dayKey(day)]; got != "unacked:trading:store-disabled" {
		t.Fatalf("Retained[%s] = %q, want unacked:trading:store-disabled", dayKey(day), got)
	}

	// The disabled node still holds the floor after the active one acks.
	purgeSetCursor(t, ctx, pool, "store-disabled", "trading", 10)
	dropped, retained, err = j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions after disabled ack: %v", err)
	}
	if contains(dropped, dayKey(day)) {
		t.Fatalf("day %s dropped despite blocked peer cursor 7", dayKey(day))
	}
	if got := retained[dayKey(day)]; got != "unacked:trading:store-blocked" {
		t.Fatalf("Retained[%s] = %q, want unacked:trading:store-blocked", dayKey(day), got)
	}

	purgeSetCursor(t, ctx, pool, "store-blocked", "trading", 10)
	dropped, retained, err = j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions after all ack: %v", err)
	}
	if !contains(dropped, dayKey(day)) {
		t.Fatalf("day %s not dropped after all peers acked; retained=%v", dayKey(day), retained)
	}

	oldSeen := base.AddDate(0, 0, -8)
	oldDay := base.AddDate(0, 0, -3)
	purgeEnsureDay(t, ctx, pool, oldDay)
	purgeSeedDay(t, ctx, pool, oldDay, "trading", 10, 1)
	purgeAddPeer(t, ctx, pool, "store-disabled-old", "store", "disabled", &oldSeen)
	purgeAddPeer(t, ctx, pool, "store-blocked-old", "store", "blocked", &oldSeen)
	purgeAddPeer(t, ctx, pool, "store-needs-old", "store", "needs_load", &oldSeen)
	purgeAddPeer(t, ctx, pool, "store-loading-old", "store", "loading", &oldSeen)
	purgeSetCursor(t, ctx, pool, "store-disabled-old", "trading", 5)
	purgeSetCursor(t, ctx, pool, "store-blocked-old", "trading", 6)
	purgeSetCursor(t, ctx, pool, "store-needs-old", "trading", 0)
	purgeSetCursor(t, ctx, pool, "store-loading-old", "trading", 0)

	nodes, err := j.MarkOfflineNodes(ctx)
	if err != nil {
		t.Fatalf("MarkOfflineNodes: %v", err)
	}
	wantNodes := map[string]bool{
		"store-loading-old": true,
	}
	if len(nodes) != len(wantNodes) {
		t.Fatalf("MarkOfflineNodes = %v, want keys %v", nodes, wantNodes)
	}
	for _, id := range nodes {
		if !wantNodes[id] {
			t.Errorf("unexpected offline node %q", id)
		}
	}
	wantStatus := map[string]string{
		"store-disabled-old": "disabled",
		"store-blocked-old":  "blocked",
		"store-needs-old":    "needs_load",
		"store-loading-old":  "needs_load",
	}
	for id, want := range wantStatus {
		var status string
		if err := pool.QueryRow(ctx, `SELECT status FROM hs_node WHERE node_id = $1`, id).Scan(&status); err != nil {
			t.Fatalf("read status of %s: %v", id, err)
		}
		if status != want {
			t.Errorf("%s status = %q, want %q", id, status, want)
		}
	}

	// Once blocked/disabled nodes are offline past max_outbox_age they leave
	// the purge floor without changing status, so the old day can drop.
	dropped, retained, err = j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions after stale blocked/disabled: %v", err)
	}
	if !contains(dropped, dayKey(oldDay)) {
		t.Fatalf("day %s not dropped after stale blocked/disabled left floor; retained=%v", dayKey(oldDay), retained)
	}
}

// TestPurge_RechecksSafetyInsideDropTransaction holds the janitor advisory
// lock after the pre-check, adds a new unacked peer, then releases the lock:
// the drop transaction must re-check cursors and retain the day.
func TestPurge_RechecksSafetyInsideDropTransaction(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
	j := newJanitor(t, pool, fake, 3)

	day := base.AddDate(0, 0, -2)
	purgeEnsureDay(t, ctx, pool, day)
	purgeSeedDay(t, ctx, pool, day, "trading", 10, 1)
	recent := base
	purgeAddPeer(t, ctx, pool, "store1", "store", "active", &recent)
	purgeSetCursor(t, ctx, pool, "store1", "trading", 10)

	conn := concConnect(t, ctx, testutil.DSN(t, pool))
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatalf("begin lock holder: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('hubsync.janitor'))`); err != nil {
		t.Fatalf("take janitor advisory lock: %v", err)
	}

	type purgeResult struct {
		dropped  []string
		retained map[string]string
		err      error
	}
	done := make(chan purgeResult, 1)
	go func() {
		dropped, retained, err := j.PurgePartitions(ctx)
		done <- purgeResult{dropped: dropped, retained: retained, err: err}
	}()

	// Wait until the purge transaction is waiting on the advisory lock.
	deadline := time.Now().Add(5 * time.Second)
	for {
		var waiting int
		if err := pool.QueryRow(ctx, `
			SELECT count(*)::int FROM pg_locks
			 WHERE locktype = 'advisory' AND NOT granted`).Scan(&waiting); err != nil {
			t.Fatalf("query pg_locks: %v", err)
		}
		if waiting > 0 {
			break
		}
		if time.Now().After(deadline) {
			_ = tx.Rollback(ctx)
			t.Fatal("janitor did not wait on the advisory lock")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// New unacked peer appears after the pre-check and before the drop.
	purgeAddPeer(t, ctx, pool, "store2-new", "store", "active", &recent)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("release advisory lock: %v", err)
	}

	res := <-done
	if res.err != nil {
		t.Fatalf("PurgePartitions: %v", res.err)
	}
	if contains(res.dropped, dayKey(day)) {
		t.Fatalf("day %s dropped without re-checking new peer inside transaction", dayKey(day))
	}
	if got := res.retained[dayKey(day)]; got != "unacked:trading:store2-new" {
		t.Fatalf("Retained[%s] = %q, want unacked:trading:store2-new", dayKey(day), got)
	}
	if !relationExists(t, pool, partName("hs_txn", day)) {
		t.Fatalf("partition hs_txn for %s missing after retained recheck", dayKey(day))
	}
}

func TestPurge_IncompleteStatsVisibilityFailsClosed(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	base := dbToday(t, pool)
	day := base.AddDate(0, 0, -2)
	purgeEnsureDay(t, ctx, pool, day)
	purgeSeedDay(t, ctx, pool, day, "trading", 10, 1)
	recent := base
	purgeAddPeer(t, ctx, pool, "store1", "store", "active", &recent)
	purgeSetCursor(t, ctx, pool, "store1", "trading", 10)

	// A superuser connection keeps another role's backend present.
	other := concConnect(t, ctx, testutil.DSN(t, pool))
	var one int
	if err := other.QueryRow(ctx, `SELECT 1`).Scan(&one); err != nil {
		t.Fatalf("other backend query: %v", err)
	}

	role := fmt.Sprintf("hs_vis_%d", time.Now().UnixNano())
	roleIdent := pgx.Identifier{role}.Sanitize()
	mustExec(t, pool, `CREATE ROLE `+roleIdent+` LOGIN PASSWORD 'vispass'`)
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DROP ROLE IF EXISTS `+roleIdent)
	})
	u, err := url.Parse(testutil.DSN(t, pool))
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	u.User = url.UserPassword(role, "vispass")
	limited, err := pgxpool.New(ctx, u.String())
	if err != nil {
		t.Fatalf("open limited pool: %v", err)
	}
	t.Cleanup(limited.Close)
	if err := limited.Ping(ctx); err != nil {
		t.Fatalf("ping limited pool: %v", err)
	}

	logh := &concLogHandler{}
	j, err := janitor.New(janitor.Options{
		Pool:       limited,
		Clock:      &clock.Fake{T: base},
		Logger:     slog.New(logh),
		DaysAhead:  3,
		LocalGroup: "hub",
	})
	if err != nil {
		t.Fatalf("janitor.New: %v", err)
	}
	dropped, retained, err := j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions: %v", err)
	}
	if len(dropped) != 0 {
		t.Fatalf("Dropped = %v, want none with incomplete stats visibility", dropped)
	}
	key := dayKey(day)
	if got := retained[key]; got != "pg_stat_activity_incomplete" {
		t.Fatalf("Retained[%s] = %q, want pg_stat_activity_incomplete", key, got)
	}
	if !relationExists(t, pool, partName("hs_txn", day)) {
		t.Fatalf("partition dropped despite incomplete stats visibility")
	}
	foundWarn := false
	for _, e := range logh.snapshot() {
		if e.level == slog.LevelWarn && (e.attrs["reason"] == "pg_stat_activity_incomplete" ||
			strings.Contains(e.msg, "pg_read_all_stats")) {
			foundWarn = true
			break
		}
	}
	if !foundWarn {
		t.Errorf("no WARN log with incomplete visibility reason; entries=%+v", logh.snapshot())
	}
}
