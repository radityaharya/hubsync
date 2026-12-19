//go:build integration

package admin_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/apply"
	"hubsync/internal/outbox"
	"hubsync/internal/syncconf"
	"hubsync/internal/testutil"
)

func rewindLocalExec(t *testing.T, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func rewindLocalQueryInt(t *testing.T, pool *pgxpool.Pool, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return n
}

func rewindLocalDay(t *testing.T, pool *pgxpool.Pool) time.Time {
	t.Helper()
	var d time.Time
	if err := pool.QueryRow(context.Background(),
		`SELECT (now() AT TIME ZONE 'UTC')::date`).Scan(&d); err != nil {
		t.Fatalf("today: %v", err)
	}
	return time.Date(d.Year(), d.Month(), d.Day(), 0, 0, 0, 0, time.UTC)
}

// rewindLocalSeedTxn inserts one committed hs_txn row and one outbox row on
// the given UTC day with the given started_at, using a chosen commit number.
func rewindLocalSeedTxn(t *testing.T, ctx context.Context, pool *pgxpool.Pool, channel string, commitNo int64, id int, startedAt time.Time) {
	t.Helper()
	day := startedAt.UTC().Truncate(24 * time.Hour)
	if _, err := pool.Exec(ctx, `SELECT hs_ensure_partitions($1::date, 1)`, day); err != nil {
		t.Fatalf("ensure partition %s: %v", day.Format("2006-01-02"), err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', $1, true)`, fmt.Sprint(commitNo)); err != nil {
		t.Fatalf("set commit_no: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.rows_' || $1, '1', true)`, channel); err != nil {
		t.Fatalf("set rows: %v", err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO hs_txn (day, channel, started_at) VALUES ($1::date, $2, $3)`,
		day, channel, startedAt); err != nil {
		t.Fatalf("insert hs_txn: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_outbox (day, channel, origin, table_name, op, pk, row_data)
		VALUES ($1::date, $2, 'store1', 'public.rewind_local', 'I',
		        jsonb_build_object('id', $3::int),
		        jsonb_build_object('id', $3::int, 'v', $4::text))`,
		day, channel, id, fmt.Sprintf("row-%d", id)); err != nil {
		t.Fatalf("insert hs_outbox: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed: %v", err)
	}
}

func rewindLocalAddSpokeSelf(t *testing.T, pool *pgxpool.Pool, nodeID string) {
	t.Helper()
	rewindLocalExec(t, pool,
		`INSERT INTO hs_node (node_id, node_group, status) VALUES ($1, 'store', 'active')
		 ON CONFLICT (node_id) DO NOTHING`, nodeID)
}

func rewindLocalDrain(t *testing.T, ctx context.Context, pool *pgxpool.Pool, channel string) *outbox.Cutter {
	t.Helper()
	cutter := outbox.New(outbox.Options{Pool: pool})
	for {
		b, err := cutter.Next(ctx, "hub", channel)
		if err != nil {
			t.Fatalf("Next(%s): %v", channel, err)
		}
		if b == nil {
			return &cutter
		}
		if err := cutter.Ack(ctx, b.ID); err != nil {
			t.Fatalf("Ack(%s): %v", channel, err)
		}
	}
}

func TestRewindLocal_IdempotentAndForwardRefused(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")
	rewindLocalAddSpokeSelf(t, pool, "store1")
	rewindLocalExec(t, pool, `INSERT INTO hs_channel (channel, max_rows) VALUES ('trading', 1)`)

	// Yesterday, not today: "today 01:00" is in the future between 00:00 and
	// 01:00 UTC and RewindLocal rightly refuses a future target.
	day := rewindLocalDay(t, pool).AddDate(0, 0, -1)
	base := day.Add(1 * time.Hour)
	rewindLocalSeedTxn(t, ctx, pool, "trading", 1, 1, base)
	rewindLocalSeedTxn(t, ctx, pool, "trading", 2, 2, base.Add(time.Minute))
	rewindLocalSeedTxn(t, ctx, pool, "trading", 3, 3, base.Add(2*time.Minute))

	cutter := outbox.New(outbox.Options{Pool: pool})
	for {
		b, err := cutter.Next(ctx, "hub", "trading")
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if b == nil {
			break
		}
		if err := cutter.Ack(ctx, b.ID); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}
	if got := rewindCursor(t, ctx, pool, "hub", "trading"); got != 3 {
		t.Fatalf("cursor before rewind = %d, want 3", got)
	}
	beforeBatches := rewindBatchIDs(t, ctx, pool, "hub", "trading")
	if len(beforeBatches) != 3 {
		t.Fatalf("batches before rewind = %d, want 3", len(beforeBatches))
	}

	to := base.Add(time.Minute)
	res, err := admin.RewindLocal(ctx, pool, to, "tester")
	if err != nil {
		t.Fatalf("RewindLocal: %v", err)
	}
	want := map[string]admin.RewindChannel{"trading": {From: 3, To: 1}}
	if !reflect.DeepEqual(res.Channels, want) {
		t.Fatalf("Channels = %+v, want %+v", res.Channels, want)
	}
	if res.BatchesReset != 2 {
		t.Fatalf("BatchesReset = %d, want 2", res.BatchesReset)
	}
	if res.Truncated || len(res.TruncatedChannels) != 0 {
		t.Fatalf("rewind result truncated = %v %v, want not truncated", res.Truncated, res.TruncatedChannels)
	}
	if got := rewindCursor(t, ctx, pool, "hub", "trading"); got != 1 {
		t.Fatalf("cursor after rewind = %d, want 1", got)
	}
	afterBatches := rewindBatchIDs(t, ctx, pool, "hub", "trading")
	if len(afterBatches) != 1 || afterBatches[0] != beforeBatches[0] {
		t.Fatalf("batches after rewind = %v, want only %s", afterBatches, beforeBatches[0])
	}

	// Idempotent: a second run with the same TS changes nothing.
	res2, err := admin.RewindLocal(ctx, pool, to, "tester")
	if err != nil {
		t.Fatalf("second RewindLocal: %v", err)
	}
	if len(res2.Channels) != 0 || res2.BatchesReset != 0 || res2.Truncated {
		t.Fatalf("second RewindLocal = %+v, want no changes", res2)
	}
	if got := rewindCursor(t, ctx, pool, "hub", "trading"); got != 1 {
		t.Fatalf("cursor after second rewind = %d, want 1", got)
	}
	if got := rewindBatchIDs(t, ctx, pool, "hub", "trading"); !reflect.DeepEqual(got, afterBatches) {
		t.Fatalf("batches after second rewind = %v, want %v", got, afterBatches)
	}

	// A future target is refused and leaves state unchanged.
	_, err = admin.RewindLocal(ctx, pool, time.Now().UTC().Add(time.Hour), "tester")
	if !errors.Is(err, admin.ErrRewindForward) {
		t.Fatalf("future RewindLocal err = %v, want ErrRewindForward", err)
	}
	if got := rewindCursor(t, ctx, pool, "hub", "trading"); got != 1 {
		t.Fatalf("cursor after refused future rewind = %d, want 1", got)
	}
}

func TestRewindLocal_RejectsHubDatabase(t *testing.T) {
	ctx := context.Background()
	h := testutil.StartHub(t)
	past := time.Now().UTC().Add(-time.Hour)

	_, err := admin.RewindLocal(ctx, h.Pool, past, "tester")
	if !errors.Is(err, admin.ErrNotSpoke) {
		t.Fatalf("RewindLocal on hub err = %v, want ErrNotSpoke", err)
	}

	empty := testutil.NewMigratedDB(t, "store1")
	_, err = admin.RewindLocal(ctx, empty, past, "tester")
	if !errors.Is(err, admin.ErrNotSpoke) {
		t.Fatalf("RewindLocal on uninitialised database err = %v, want ErrNotSpoke", err)
	}
}

func TestRewindLocal_TruncatedWarning(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")
	rewindLocalAddSpokeSelf(t, pool, "store1")
	rewindLocalExec(t, pool, `INSERT INTO hs_channel (channel, max_rows) VALUES ('trading', 1)`)

	today := rewindLocalDay(t, pool)
	oldDay := today.AddDate(0, 0, -5)
	oldStartedA := oldDay.Add(10 * time.Hour)
	oldStartedB := oldDay.Add(11 * time.Hour)
	// Recent rows: yesterday, so they are never in the future (see above).
	todayStartedA := today.AddDate(0, 0, -1).Add(1 * time.Hour)
	todayStartedB := today.AddDate(0, 0, -1).Add(2 * time.Hour)

	rewindLocalSeedTxn(t, ctx, pool, "trading", 1, 1, oldStartedA)
	rewindLocalSeedTxn(t, ctx, pool, "trading", 2, 2, oldStartedB)
	rewindLocalSeedTxn(t, ctx, pool, "trading", 3, 3, todayStartedA)
	rewindLocalSeedTxn(t, ctx, pool, "trading", 4, 4, todayStartedB)
	rewindLocalDrain(t, ctx, pool, "trading")
	if got := rewindCursor(t, ctx, pool, "hub", "trading"); got != 4 {
		t.Fatalf("cursor before rewind = %d, want 4", got)
	}

	// Purge the old day's partitions of hs_txn and hs_outbox, as the janitor
	// does after a day is fully acked.
	suffix := oldDay.Format("20060102")
	rewindLocalExec(t, pool, fmt.Sprintf(`ALTER TABLE hs_txn DETACH PARTITION public.%s`,
		"hs_txn_"+suffix))
	rewindLocalExec(t, pool, fmt.Sprintf(`ALTER TABLE hs_outbox DETACH PARTITION public.%s`,
		"hs_outbox_"+suffix))
	rewindLocalExec(t, pool, "DROP TABLE public."+"hs_txn_"+suffix)
	rewindLocalExec(t, pool, "DROP TABLE public."+"hs_outbox_"+suffix)

	to := oldDay.Add(12 * time.Hour)
	res, err := admin.RewindLocal(ctx, pool, to, "tester")
	if err != nil {
		t.Fatalf("RewindLocal: %v", err)
	}
	if !res.Truncated {
		t.Fatalf("Truncated = false, want true for a rewind before the purged partition")
	}
	if !reflect.DeepEqual(res.TruncatedChannels, []string{"trading"}) {
		t.Fatalf("TruncatedChannels = %v, want [trading]", res.TruncatedChannels)
	}
	want := map[string]admin.RewindChannel{"trading": {From: 4, To: 2}}
	if !reflect.DeepEqual(res.Channels, want) {
		t.Fatalf("Channels = %+v, want %+v", res.Channels, want)
	}
	if res.BatchesReset != 2 {
		t.Fatalf("BatchesReset = %d, want 2", res.BatchesReset)
	}
	if got := rewindCursor(t, ctx, pool, "hub", "trading"); got != 2 {
		t.Fatalf("cursor after truncated rewind = %d, want oldest retained 3 - 1 = 2", got)
	}

	// Next re-cuts from the oldest retained transaction.
	b, err := outbox.New(outbox.Options{Pool: pool}).Next(ctx, "hub", "trading")
	if err != nil || b == nil {
		t.Fatalf("Next after truncated rewind = (%+v, %v), want batch", b, err)
	}
	if b.FromNo != 2 || b.ToNo != 3 {
		t.Fatalf("recut batch range = (%d,%d], want (2,3]", b.FromNo, b.ToNo)
	}
}

func TestRewindLocal_TruncatedWhenAllChannelHistoryPurged(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")
	rewindLocalAddSpokeSelf(t, pool, "store1")
	for _, ch := range []string{"trading", "unused"} {
		rewindLocalExec(t, pool, `INSERT INTO hs_channel (channel, max_rows) VALUES ($1, 1)`, ch)
	}

	today := rewindLocalDay(t, pool)
	oldDay := today.AddDate(0, 0, -5)
	idleDay := today.AddDate(0, 0, -2)

	rewindLocalSeedTxn(t, ctx, pool, "trading", 1, 1, oldDay.Add(10*time.Hour))
	rewindLocalSeedTxn(t, ctx, pool, "trading", 2, 2, oldDay.Add(11*time.Hour))
	rewindLocalDrain(t, ctx, pool, "trading")
	if got := rewindCursor(t, ctx, pool, "hub", "trading"); got != 2 {
		t.Fatalf("cursor before rewind = %d, want 2", got)
	}
	rewindLocalExec(t, pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('hub', 'unused', 0)`)

	suffix := oldDay.Format("20060102")
	rewindLocalExec(t, pool, fmt.Sprintf(`ALTER TABLE hs_txn DETACH PARTITION public.%s`, "hs_txn_"+suffix))
	rewindLocalExec(t, pool, fmt.Sprintf(`ALTER TABLE hs_outbox DETACH PARTITION public.%s`, "hs_outbox_"+suffix))
	rewindLocalExec(t, pool, "DROP TABLE public."+"hs_txn_"+suffix)
	rewindLocalExec(t, pool, "DROP TABLE public."+"hs_outbox_"+suffix)

	res, err := admin.RewindLocal(ctx, pool, oldDay.Add(12*time.Hour), "tester")
	if err != nil {
		t.Fatalf("RewindLocal (all history purged): %v", err)
	}
	if !res.Truncated {
		t.Fatalf("Truncated = false, want true when all channel history was purged")
	}
	if !reflect.DeepEqual(res.TruncatedChannels, []string{"trading"}) {
		t.Fatalf("TruncatedChannels = %v, want [trading]", res.TruncatedChannels)
	}
	if len(res.Channels) != 0 || res.BatchesReset != 0 {
		t.Fatalf("Channels=%+v BatchesReset=%d, want no cursor movement or batch reset", res.Channels, res.BatchesReset)
	}
	if got := rewindCursor(t, ctx, pool, "hub", "trading"); got != 2 {
		t.Fatalf("trading cursor = %d, want unchanged 2", got)
	}
	if got := rewindCursor(t, ctx, pool, "hub", "unused"); got != 0 {
		t.Fatalf("unused cursor = %d, want unchanged 0", got)
	}

	// Negative control: idle day whose partition IS still attached.
	rewindLocalExec(t, pool, `SELECT hs_ensure_partitions($1::date, 1)`, idleDay)
	idleRes, err := admin.RewindLocal(ctx, pool, idleDay.Add(12*time.Hour), "tester")
	if err != nil {
		t.Fatalf("RewindLocal (idle retained day): %v", err)
	}
	if idleRes.Truncated || len(idleRes.TruncatedChannels) != 0 || len(idleRes.Channels) != 0 {
		t.Fatalf("idle day RewindLocal = %+v, want not truncated and no changes", idleRes)
	}
}

// ---- End-to-end hub restore with the in-process harness ----

const rewindLocalDDL = `CREATE TABLE public.rewind_local_sale (
	id int  PRIMARY KEY,
	v  text NOT NULL
)`

const rewindLocalConfig = `version: 1
channels:
  trading:
    priority: 20
    max_rows: 2
tables:
  public.rewind_local_sale:
    channel: trading
    capture: row
routes:
  - tables: [public.rewind_local_sale]
    flows: [store->hub]
`

func rewindLocalApplyConfig(t *testing.T, pool *pgxpool.Pool) int64 {
	t.Helper()
	f, err := syncconf.Parse([]byte(rewindLocalConfig))
	if err != nil {
		t.Fatalf("parse sync config: %v", err)
	}
	res, err := admin.Apply(context.Background(), pool, f, admin.ApplyOptions{Confirm: true})
	if err != nil {
		t.Fatalf("admin.Apply: %v", err)
	}
	return res.ConfigVersion
}

func rewindLocalWaitFor(t *testing.T, timeout time.Duration, what string, cond func() (bool, error)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ok, err := cond()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: not done within %s", what, timeout)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestRewindLocal_ResendsAckedRows(t *testing.T) {
	ctx := context.Background()
	h := testutil.StartHub(t)
	agents := testutil.StartAgents(t, h, 1, testutil.WithAgentPollInterval(50*time.Millisecond))
	a := agents[0]

	rewindLocalExec(t, h.Pool, rewindLocalDDL)
	rewindLocalExec(t, a.Pool, rewindLocalDDL)
	cfgVersion := rewindLocalApplyConfig(t, h.Pool)
	rewindLocalExec(t, h.Pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, a.NodeID)

	rewindLocalWaitFor(t, 20*time.Second, "spoke config and capture", func() (bool, error) {
		var version int64
		if err := a.Pool.QueryRow(ctx, `
			SELECT coalesce((SELECT value::bigint FROM hs_meta WHERE key = 'config_version'), 0)`).Scan(&version); err != nil {
			return false, err
		}
		if version < cfgVersion {
			return false, nil
		}
		var triggers int64
		if err := a.Pool.QueryRow(ctx, `
			SELECT count(*) FROM pg_trigger tg
			  JOIN pg_class c ON c.oid = tg.tgrelid
			  JOIN pg_namespace ns ON ns.oid = c.relnamespace
			 WHERE ns.nspname = 'public' AND c.relname = 'rewind_local_sale'
			   AND NOT tg.tgisinternal`).Scan(&triggers); err != nil {
			return false, err
		}
		return triggers > 0, nil
	})
	rewindLocalWaitFor(t, 20*time.Second, "spoke active hello", func() (bool, error) {
		resp, _, ok := a.Agent.LastHello()
		return ok && resp.NodeStatus == "active", nil
	})

	// Six single-row transactions become acked batches of at most two rows
	// (max_rows 2). The exact count depends on when the cutter runs, but it is
	// always at least three.
	for i := 1; i <= 6; i++ {
		rewindLocalExec(t, a.Pool,
			`INSERT INTO public.rewind_local_sale (id, v) VALUES ($1, $2)`,
			i, fmt.Sprintf("v%d", i))
	}
	rewindLocalWaitFor(t, 30*time.Second, "hub receives all rows and spoke cursor acks", func() (bool, error) {
		var hubRows, maxCommit, acked int64
		if err := h.Pool.QueryRow(ctx, `SELECT count(*) FROM public.rewind_local_sale`).Scan(&hubRows); err != nil {
			return false, err
		}
		if err := a.Pool.QueryRow(ctx, `
			SELECT coalesce(max(commit_no), 0) FROM hs_txn
			 WHERE channel = 'trading' AND commit_no IS NOT NULL`).Scan(&maxCommit); err != nil {
			return false, err
		}
		if err := a.Pool.QueryRow(ctx, `
			SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = 'hub' AND channel = 'trading'), 0)`).Scan(&acked); err != nil {
			return false, err
		}
		return hubRows == 6 && maxCommit >= 6 && acked >= maxCommit, nil
	})
	spokeBatches := rewindLocalQueryInt(t, a.Pool,
		`SELECT count(*) FROM hs_batch WHERE peer = 'hub' AND channel = 'trading'`)
	if spokeBatches < 2 {
		t.Fatalf("spoke acked batches = %d, want at least 2", spokeBatches)
	}
	if got := rewindLocalQueryInt(t, h.Pool,
		`SELECT count(*) FROM hs_applied_batch WHERE peer = $1`, a.NodeID); got < spokeBatches {
		t.Fatalf("hub applied batches = %d, want >= %d", got, spokeBatches)
	}

	// Simulate a hub restored from an older backup: the rows and the
	// applied-batch records for this spoke are gone.
	rewindLocalExec(t, h.Pool, `DELETE FROM public.rewind_local_sale`)
	rewindLocalExec(t, h.Pool, `DELETE FROM hs_applied_batch WHERE peer = $1`, a.NodeID)
	if got := rewindLocalQueryInt(t, h.Pool, `SELECT count(*) FROM public.rewind_local_sale`); got != 0 {
		t.Fatalf("hub rows after restore simulation = %d, want 0", got)
	}

	var minStarted time.Time
	var minCommit, maxCommit int64
	if err := a.Pool.QueryRow(ctx, `
		SELECT min(started_at), min(commit_no), max(commit_no)
		  FROM hs_txn
		 WHERE channel = 'trading' AND commit_no IS NOT NULL`).
		Scan(&minStarted, &minCommit, &maxCommit); err != nil {
		t.Fatalf("read spoke txns: %v", err)
	}

	res, err := admin.RewindLocal(ctx, a.Pool, minStarted, "tester")
	if err != nil {
		t.Fatalf("RewindLocal: %v", err)
	}
	if res.Truncated {
		t.Fatalf("RewindLocal unexpectedly truncated: %v", res.TruncatedChannels)
	}
	want := map[string]admin.RewindChannel{"trading": {From: maxCommit, To: minCommit - 1}}
	if !reflect.DeepEqual(res.Channels, want) {
		t.Fatalf("Channels = %+v, want %+v", res.Channels, want)
	}
	if res.BatchesReset != int(spokeBatches) {
		t.Fatalf("BatchesReset = %d, want %d", res.BatchesReset, spokeBatches)
	}

	// The in-process agent sees the rewound cursor and re-pushes; the hub
	// applies because its applied-batch records were lost.
	rewindLocalWaitFor(t, 30*time.Second, "hub regains all rows after re-push", func() (bool, error) {
		var hubRows, acked int64
		if err := h.Pool.QueryRow(ctx, `SELECT count(*) FROM public.rewind_local_sale`).Scan(&hubRows); err != nil {
			return false, err
		}
		if err := a.Pool.QueryRow(ctx, `
			SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = 'hub' AND channel = 'trading'), 0)`).Scan(&acked); err != nil {
			return false, err
		}
		return hubRows == 6 && acked >= maxCommit, nil
	})
	if got := rewindLocalQueryInt(t, h.Pool,
		`SELECT count(*) FROM hs_applied_batch WHERE peer = $1`, a.NodeID); got < 3 {
		t.Fatalf("hub applied batches after re-push = %d, want >= 3 (6 rows, max_rows 2)", got)
	}
	spokeRows := rewindLocalReadRows(t, a.Pool)
	hubRows := rewindLocalReadRows(t, h.Pool)
	if !reflect.DeepEqual(spokeRows, hubRows) {
		t.Fatalf("hub rows %v != spoke rows %v", hubRows, spokeRows)
	}
}

func rewindLocalReadRows(t *testing.T, pool *pgxpool.Pool) []string {
	t.Helper()
	rows, err := pool.Query(context.Background(),
		`SELECT id || ':' || v FROM public.rewind_local_sale ORDER BY id`)
	if err != nil {
		t.Fatalf("read rows: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatalf("scan row: %v", err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	sort.Strings(out)
	return out
}

// An open batch can already carry an epoch above what the clock now yields (a
// clock stepped back, or a bump in the same microsecond). The rewind floor must
// still end above it, or the receiver refuses the re-served batch.
func TestRewindLocal_FloorClearsAnOpenBatchEpochAboveTheClock(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")
	rewindLocalAddSpokeSelf(t, pool, "store1")
	rewindLocalExec(t, pool, `INSERT INTO hs_channel (channel, max_rows) VALUES ('trading', 1)`)

	day := rewindLocalDay(t, pool).AddDate(0, 0, -1)
	base := day.Add(1 * time.Hour)
	for i := 1; i <= 3; i++ {
		rewindLocalSeedTxn(t, ctx, pool, "trading", int64(i), i, base.Add(time.Duration(i)*time.Minute))
	}
	cutter := outbox.New(outbox.Options{Pool: pool})
	b, err := cutter.Next(ctx, "hub", "trading")
	if err != nil || b == nil {
		t.Fatalf("Next: %v %v", b, err)
	}
	future := rewindLocalQueryInt(t, pool, `SELECT (extract(epoch FROM clock_timestamp()) * 1000000)::bigint + 3600000000`)
	rewindLocalExec(t, pool, `UPDATE hs_batch SET epoch = $2 WHERE batch_id = $1`, b.ID, future)

	if _, err := admin.RewindLocal(ctx, pool, base.Add(30*time.Minute), "tester"); err != nil {
		t.Fatalf("RewindLocal: %v", err)
	}
	if got := rewindLocalQueryInt(t, pool, `SELECT epoch FROM hs_batch WHERE batch_id = $1`, b.ID); got <= future {
		t.Fatalf("open batch epoch = %d after rewind, want > %d (the receiver refuses a batch that did not move up)", got, future)
	}
}

// A rewind moves unacked batches and channels without a cursor row into the
// new epoch too, so the hub does not refuse them as a re-cut range.
func TestRewindLocal_BumpsOpenBatchesAndCursorlessChannels(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")
	rewindLocalAddSpokeSelf(t, pool, "store1")
	rewindLocalExec(t, pool, `INSERT INTO hs_channel (channel, max_rows) VALUES ('trading', 1), ('other', 1)`)

	day := rewindLocalDay(t, pool).AddDate(0, 0, -1)
	base := day.Add(1 * time.Hour)
	for i := 1; i <= 3; i++ {
		rewindLocalSeedTxn(t, ctx, pool, "trading", int64(i), i, base.Add(time.Duration(i)*time.Minute))
	}
	cutter := outbox.New(outbox.Options{Pool: pool})
	// Cut one batch and leave it unacked, so it stays open.
	b, err := cutter.Next(ctx, "hub", "trading")
	if err != nil || b == nil {
		t.Fatalf("Next: %v %v", b, err)
	}
	before := rewindLocalQueryInt(t, pool, `SELECT epoch FROM hs_batch WHERE batch_id = $1`, b.ID)

	if _, err := admin.RewindLocal(ctx, pool, base.Add(30*time.Minute), "tester"); err != nil {
		t.Fatalf("RewindLocal: %v", err)
	}
	floor := rewindLocalQueryInt(t, pool, `SELECT value::bigint FROM hs_meta WHERE key = 'epoch_floor:hub'`)
	if floor <= before {
		t.Fatalf("floor = %d, want > batch epoch before %d", floor, before)
	}
	if n := rewindLocalQueryInt(t, pool,
		`SELECT count(*) FROM hs_batch WHERE peer = 'hub' AND status IN ('ready','sent','failed') AND epoch < $1`, floor); n != 0 {
		t.Fatalf("%d open batch(es) still below the floor %d", n, floor)
	}

	// A channel with no cursor row takes the floor for its first batch.
	rewindLocalSeedTxn(t, ctx, pool, "other", 10, 10, base.Add(40*time.Minute))
	nb, err := cutter.Next(ctx, "hub", "other")
	if err != nil || nb == nil {
		t.Fatalf("Next(other): %v %v", nb, err)
	}
	if got := rewindLocalQueryInt(t, pool, `SELECT epoch FROM hs_batch WHERE batch_id = $1`, nb.ID); got < floor {
		t.Fatalf("batch on a cursor-less channel epoch = %d, want >= floor %d", got, floor)
	}
}

// A batch the receiver refused until it passed max_attempts is blocked. The
// rewind moves it to the new epoch, which is the fix for that refusal, so it
// must be sendable again without a separate `admin batch retry`.
func TestRewindLocal_UnblocksFailedOpenBatch(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")
	rewindLocalAddSpokeSelf(t, pool, "store1")
	rewindLocalExec(t, pool, `INSERT INTO hs_channel (channel, max_rows) VALUES ('trading', 1)`)

	day := rewindLocalDay(t, pool).AddDate(0, 0, -1)
	base := day.Add(1 * time.Hour)
	for i := 1; i <= 3; i++ {
		rewindLocalSeedTxn(t, ctx, pool, "trading", int64(i), i, base.Add(time.Duration(i)*time.Minute))
	}
	cutter := outbox.New(outbox.Options{Pool: pool})
	b, err := cutter.Next(ctx, "hub", "trading")
	if err != nil || b == nil {
		t.Fatalf("Next: %v %v", b, err)
	}
	for i := 0; i < 11; i++ {
		if err := cutter.Fail(ctx, b.ID, apply.ErrPositionMismatch); err != nil && !errors.Is(err, outbox.ErrBatchBlocked) {
			t.Fatalf("Fail: %v", err)
		}
	}

	if _, err := admin.RewindLocal(ctx, pool, base.Add(30*time.Minute), "tester"); err != nil {
		t.Fatalf("RewindLocal: %v", err)
	}
	var status string
	var attempts int
	if err := pool.QueryRow(ctx, `SELECT status, attempts FROM hs_batch WHERE batch_id = $1`, b.ID).Scan(&status, &attempts); err != nil {
		t.Fatalf("read batch: %v", err)
	}
	if status == "failed" || attempts != 0 {
		t.Fatalf("batch after rewind = %s/%d attempts, want sendable (not failed, 0 attempts)", status, attempts)
	}
}
