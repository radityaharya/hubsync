//go:build integration

package restore

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
)

func restoreSpokeTodayUTC(t testing.TB, ctx context.Context, pool *pgxpool.Pool) time.Time {
	t.Helper()
	var d time.Time
	if err := pool.QueryRow(ctx,
		`SELECT (now() AT TIME ZONE 'UTC')::date`).Scan(&d); err != nil {
		t.Fatalf("read spoke current date: %v", err)
	}
	return time.Date(d.Year(), d.Month(), d.Day(), 0, 0, 0, 0, time.UTC)
}

func restoreMoveTradingRowsToDay(t testing.TB, ctx context.Context, pool *pgxpool.Pool, day time.Time, startedAt time.Time) {
	t.Helper()
	restoreExec(t, ctx, pool, `SELECT hs_ensure_partitions($1::date, 1)`, day.Format("2006-01-02"))
	// Move both the txn row and its outbox rows in one statement/transaction
	// so a concurrent cutter never sees hs_txn and hs_outbox on different days.
	restoreExec(t, ctx, pool, `
		WITH moved_txn AS (
			UPDATE hs_txn
			   SET day = $1::date, started_at = $2
			 WHERE channel = 'trading'
			RETURNING 1
		), moved_outbox AS (
			UPDATE hs_outbox
			   SET day = $1::date
			 WHERE channel = 'trading'
			RETURNING 1
		)
		SELECT (SELECT count(*) FROM moved_txn) + (SELECT count(*) FROM moved_outbox)`,
		day.Format("2006-01-02"), startedAt)
}

func restorePurgeDayPartitions(t testing.TB, ctx context.Context, pool *pgxpool.Pool, day time.Time) {
	t.Helper()
	suffix := day.Format("20060102")
	for _, parent := range []string{"hs_txn", "hs_outbox"} {
		part := parent + "_" + suffix
		var exists bool
		if err := pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, "public."+part).Scan(&exists); err != nil {
			t.Fatalf("check partition %s: %v", part, err)
		}
		if !exists {
			continue
		}
		restoreExec(t, ctx, pool,
			fmt.Sprintf(`ALTER TABLE public.%s DETACH PARTITION public.%s`, parent, part))
		restoreExec(t, ctx, pool, fmt.Sprintf(`DROP TABLE public.%s`, part))
	}
}

func restoreWaitHubSaleCount(t testing.TB, ctx context.Context, h *restoreHub, want int64, timeout time.Duration) {
	t.Helper()
	waitFor(t, timeout, fmt.Sprintf("hub sale count %d", want), func() (bool, error) {
		var n int64
		if err := h.pool.QueryRow(ctx, `SELECT count(*) FROM public.sale`).Scan(&n); err != nil {
			return false, err
		}
		return n == want, nil
	})
}

// TestRestore1b_TruncatedNeedsBackfill covers the retention edge of D-025:
// after a hub restore, the spoke's old outbox partition has been purged, so
// admin rewind --local reports Truncated and only re-sends retained history.
// The hub converges to the full union once the operator runs admin backfill.
func TestRestore1b_TruncatedNeedsBackfill(t *testing.T) {
	ctx := context.Background()
	h := newRestoreHub(t)
	s := newRestoreSpoke(t, ctx, h, "store1")
	h.start(t)
	s.startAgent(t, h.url)
	restoreWaitSpokeReady(t, ctx, h, s, restoreLoadTimeout)

	// Snapshot the empty hub before any spoke rows; restoring it later loses
	// both the old and recent spoke batches.
	snapName := h.dbName + "_snap"
	restoreDropDatabaseQuiet(h.adminDSN, snapName)
	t.Cleanup(func() { restoreDropDatabaseQuiet(h.adminDSN, snapName) })
	s.stopAgent(t, true)
	h.snapshot(t, ctx, snapName)
	helloAfter := time.Now().UTC()
	s.startAgent(t, h.url)
	waitFor(t, restoreQuiesceTimeout, "agent hello after hub snapshot", func() (bool, error) {
		var seen bool
		if err := h.pool.QueryRow(ctx,
			`SELECT last_seen > $2 FROM hs_node WHERE node_id = $1`, s.nodeID, helloAfter).Scan(&seen); err != nil {
			return false, err
		}
		return seen, nil
	})
	time.Sleep(150 * time.Millisecond)

	// Old batch on a partition five days in the past, already acked and
	// applied; the spoke's app rows stay but the outbox/txn partition will be
	// purged like the janitor does after the day is fully acked.
	oldDay := restoreSpokeTodayUTC(t, ctx, s.pool).AddDate(0, 0, -5)
	writeSales(t, ctx, s.pool, 1, 1, 25)
	restoreMoveTradingRowsToDay(t, ctx, s.pool, oldDay, oldDay.Add(10*time.Hour))
	restoreWaitHubSaleCount(t, ctx, h, 25, restoreQuiesceTimeout)
	restoreWaitSpokePushDrained(t, ctx, s, restoreQuiesceTimeout)

	// Recent batch retained today; this is all the spoke can re-push after
	// the old partition is gone.
	writeSales(t, ctx, s.pool, 1, 1001, 25)
	restoreWaitHubSaleCount(t, ctx, h, 50, restoreQuiesceTimeout)
	restoreWaitSpokePushDrained(t, ctx, s, restoreQuiesceTimeout)

	// Purge the old day's hs_txn and hs_outbox partitions on the spoke.
	restorePurgeDayPartitions(t, ctx, s.pool, oldDay)
	retainedCommit := restoreQueryInt(t, ctx, s.pool,
		`SELECT max(commit_no) FROM hs_txn WHERE channel = 'trading' AND commit_no IS NOT NULL`)
	if retained := restoreQueryInt(t, ctx, s.pool,
		`SELECT count(*) FROM hs_txn WHERE channel = 'trading'`); retained != 1 {
		t.Fatalf("retained trading txns after purge = %d, want 1", retained)
	}
	preRewindCursor := restoreQueryInt(t, ctx, s.pool,
		`SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = 'hub' AND channel = 'trading'), 0)`)
	if preRewindCursor != retainedCommit {
		t.Fatalf("spoke cursor before local rewind = %d, want retained commit %d",
			preRewindCursor, retainedCommit)
	}

	// Phase C: replace the hub database with the empty pre-sales snapshot.
	s.stopAgent(t, true)
	h.restoreFromSnapshot(t, ctx, snapName)
	if got := restoreQueryInt(t, ctx, h.pool, `SELECT count(*) FROM public.sale`); got != 0 {
		t.Fatalf("restored hub sale rows = %d, want 0", got)
	}

	// RewindLocal with TS in the purged old day: the spoke still has the
	// recent transaction, so the cursor is clamped to oldest retained - 1 and
	// Truncated is reported for the purged history.
	to := oldDay.Add(12 * time.Hour)
	res, err := admin.RewindLocal(ctx, s.pool, to, "restore-rehearsal")
	if err != nil {
		t.Fatalf("admin.RewindLocal(%s): %v", to.Format(time.RFC3339), err)
	}
	if !res.Truncated {
		t.Fatalf("RewindLocal Truncated = false, want true for a purged old partition")
	}
	if !reflect.DeepEqual(res.TruncatedChannels, []string{restoreChannelTrading}) {
		t.Fatalf("TruncatedChannels = %v, want [%s]", res.TruncatedChannels, restoreChannelTrading)
	}
	wantChannels := map[string]admin.RewindChannel{
		restoreChannelTrading: {From: retainedCommit, To: retainedCommit - 1},
	}
	if !reflect.DeepEqual(res.Channels, wantChannels) {
		t.Fatalf("RewindLocal Channels = %+v, want %+v", res.Channels, wantChannels)
	}

	// Let the agent re-push only the retained recent transaction. The hub
	// gets the 25 recent rows but still lacks the 25 old rows.
	s.startAgent(t, h.url)
	restoreWaitHubSaleCount(t, ctx, h, 25, restoreQuiesceTimeout)
	restoreWaitSpokePushDrained(t, ctx, s, restoreQuiesceTimeout)
	if got := restoreQueryInt(t, ctx, h.pool,
		`SELECT count(*) FROM public.sale WHERE sale_id < 1001`); got != 0 {
		t.Fatalf("hub has %d old sale rows after truncated local rewind, want 0", got)
	}

	// Operator runs admin backfill on the spoke: all current app rows are
	// re-emitted, the purged old rows included, and the hub converges.
	bf := restoreRunBackfill(t, ctx, s, "public.sale")
	if bf.Rows != 50 || bf.Chunks != 1 {
		t.Fatalf("backfill public.sale = %+v, want rows=50 chunks=1", bf)
	}
	waitCondition(t, restoreQuiesceTimeout, "hub converges after backfill",
		func() (bool, string) { return saleUnionProblem(ctx, h, []*restoreSpoke{s}, 50) })
	restoreWaitSpokePushDrained(t, ctx, s, restoreQuiesceTimeout)
	if got := restoreQueryInt(t, ctx, h.pool, `SELECT count(*) FROM public.sale`); got != 50 {
		t.Fatalf("hub sale rows after backfill = %d, want 50", got)
	}
	restoreAssertNoDuplicateApplied(t, ctx, h.pool, "hub")
	restoreAssertNoDuplicateApplied(t, ctx, s.pool, s.nodeID)
}
