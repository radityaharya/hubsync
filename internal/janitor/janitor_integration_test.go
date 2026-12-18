//go:build integration

package janitor_test

import (
	"context"
	"database/sql"
	"io"
	"log/slog"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/janitor"
	"hubsync/internal/testutil"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func dbToday(t *testing.T, pool *pgxpool.Pool) time.Time {
	t.Helper()
	var d time.Time
	if err := pool.QueryRow(context.Background(),
		"SELECT (now() AT TIME ZONE 'UTC')::date").Scan(&d); err != nil {
		t.Fatalf("query db today: %v", err)
	}
	return time.Date(d.Year(), d.Month(), d.Day(), 12, 0, 0, 0, time.UTC)
}

func dayKey(d time.Time) string { return d.UTC().Format("2006-01-02") }

func partName(table string, d time.Time) string {
	return table + "_" + d.UTC().Format("20060102")
}

func mustExec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

func relationExists(t *testing.T, pool *pgxpool.Pool, name string) bool {
	t.Helper()
	var ok bool
	if err := pool.QueryRow(context.Background(),
		"SELECT to_regclass($1) IS NOT NULL", "public."+name).Scan(&ok); err != nil {
		t.Fatalf("to_regclass(%s): %v", name, err)
	}
	return ok
}

func assertAttached(t *testing.T, pool *pgxpool.Pool, parent, child string, want bool) {
	t.Helper()
	var got bool
	if err := pool.QueryRow(context.Background(), `
		SELECT EXISTS (
			SELECT 1 FROM pg_inherits i
			WHERE i.inhparent = to_regclass($1)::oid
			  AND i.inhrelid = to_regclass($2)::oid
		)`, "public."+parent, "public."+child).Scan(&got); err != nil {
		t.Fatalf("pg_inherits %s/%s: %v", parent, child, err)
	}
	if got != want {
		t.Fatalf("%s attached to %s = %v, want %v", child, parent, got, want)
	}
}

func newJanitor(t *testing.T, pool *pgxpool.Pool, c clock.Clock, daysAhead int) *janitor.Janitor {
	t.Helper()
	j, err := janitor.New(janitor.Options{
		Pool:       pool,
		Clock:      c,
		Logger:     discardLogger(),
		DaysAhead:  daysAhead,
		LocalGroup: "hub",
	})
	if err != nil {
		t.Fatalf("janitor.New: %v", err)
	}
	return j
}

func insertTxnRow(t *testing.T, pool *pgxpool.Pool, day time.Time, channel string) {
	t.Helper()
	mustExec(t, pool, `INSERT INTO hs_txn (day, channel) VALUES ($1, $2)`, day, channel)
}

func insertOutboxRows(t *testing.T, pool *pgxpool.Pool, day time.Time, channel string, n int) {
	t.Helper()
	for i := 1; i <= n; i++ {
		mustExec(t, pool, `
			INSERT INTO hs_outbox (day, channel, origin, table_name, op, pk, row_data)
			VALUES ($1, $2, 'hub', 'public.items', 'I',
			        jsonb_build_object('id', $3::int),
			        jsonb_build_object('id', $3::int, 'v', $4::int))`,
			day, channel, i, i*10)
	}
}

type txnRow struct {
	Day       string
	Txid      string
	Channel   string
	CommitNo  sql.NullInt64
	RowCount  int
	StartedAt time.Time
}

func readTxnRows(t *testing.T, pool *pgxpool.Pool, day time.Time) []txnRow {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
		SELECT day::text, txid::text, channel, commit_no, row_count, started_at
		FROM hs_txn WHERE day = $1
		ORDER BY channel, txid::text`, day)
	if err != nil {
		t.Fatalf("query hs_txn: %v", err)
	}
	defer rows.Close()
	var out []txnRow
	for rows.Next() {
		var r txnRow
		if err := rows.Scan(&r.Day, &r.Txid, &r.Channel, &r.CommitNo, &r.RowCount, &r.StartedAt); err != nil {
			t.Fatalf("scan hs_txn: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows hs_txn: %v", err)
	}
	return out
}

type outboxRow struct {
	Day       string
	Seq       int64
	Txid      string
	Channel   string
	Origin    string
	TableName string
	Op        string
	PK        string
	RowData   string
}

func readOutboxRows(t *testing.T, pool *pgxpool.Pool, day time.Time) []outboxRow {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
		SELECT day::text, seq, txid::text, channel, origin, table_name, op::text,
		       pk::text, row_data::text
		FROM hs_outbox WHERE day = $1
		ORDER BY seq`, day)
	if err != nil {
		t.Fatalf("query hs_outbox: %v", err)
	}
	defer rows.Close()
	var out []outboxRow
	for rows.Next() {
		var r outboxRow
		if err := rows.Scan(&r.Day, &r.Seq, &r.Txid, &r.Channel, &r.Origin,
			&r.TableName, &r.Op, &r.PK, &r.RowData); err != nil {
			t.Fatalf("scan hs_outbox: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows hs_outbox: %v", err)
	}
	return out
}

func contains(xs []string, want string) bool {
	for _, x := range xs {
		if x == want {
			return true
		}
	}
	return false
}

func TestJanitorRunOnce_Idempotent(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
	j := newJanitor(t, pool, fake, 3)

	res1, err := j.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce #1: %v", err)
	}
	if len(res1.Created) != 0 {
		t.Fatalf("Created = %v, want none on a freshly migrated DB", res1.Created)
	}
	if len(res1.Failed) != 0 {
		t.Fatalf("Failed = %v, want none", res1.Failed)
	}
	if len(res1.Repaired) != 0 {
		t.Fatalf("Repaired = %v, want none", res1.Repaired)
	}
	for _, k := range []string{"hs_txn_default", "hs_outbox_default"} {
		if res1.DefaultRows[k] != 0 {
			t.Fatalf("DefaultRows[%s] = %d, want 0", k, res1.DefaultRows[k])
		}
	}

	res2, err := j.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce #2: %v", err)
	}
	if len(res2.Created) != 0 {
		t.Fatalf("Created on second run = %v, want none", res2.Created)
	}
	if len(res2.Failed) != 0 {
		t.Fatalf("Failed on second run = %v, want none", res2.Failed)
	}

	for i := 0; i <= 3; i++ {
		d := base.AddDate(0, 0, i)
		for _, tbl := range []string{"hs_txn", "hs_outbox"} {
			if !relationExists(t, pool, partName(tbl, d)) {
				t.Errorf("missing partition %s", partName(tbl, d))
			}
		}
	}
}

func TestJanitorRunOnce_AdvancesClock(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
	j := newJanitor(t, pool, fake, 3)

	if _, err := j.RunOnce(ctx); err != nil {
		t.Fatalf("initial RunOnce: %v", err)
	}

	fake.Advance(48 * time.Hour)
	res, err := j.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce after advance: %v", err)
	}
	wantCreated := []string{dayKey(base.AddDate(0, 0, 4)), dayKey(base.AddDate(0, 0, 5))}
	if !reflect.DeepEqual(res.Created, wantCreated) {
		t.Fatalf("Created = %v, want %v", res.Created, wantCreated)
	}
	if len(res.Failed) != 0 {
		t.Fatalf("Failed = %v, want none", res.Failed)
	}
	for _, offset := range []int{4, 5} {
		d := base.AddDate(0, 0, offset)
		for _, tbl := range []string{"hs_txn", "hs_outbox"} {
			if !relationExists(t, pool, partName(tbl, d)) {
				t.Errorf("missing partition %s", partName(tbl, d))
			}
		}
	}
	cnt, err := j.PartitionCount(ctx)
	if err != nil {
		t.Fatalf("PartitionCount: %v", err)
	}
	// After the purge only today (base+2) through base+5 remain attached;
	// base and base+1 were empty old days and were dropped.
	if cnt != 4 {
		t.Fatalf("PartitionCount = %d, want 4", cnt)
	}

	res2, err := j.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce repeat: %v", err)
	}
	if len(res2.Created) != 0 {
		t.Fatalf("Created on repeat = %v, want none", res2.Created)
	}
}

func TestJanitorRunOnce_RepairsDefaultRows(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
	j := newJanitor(t, pool, fake, 3)

	d := base.AddDate(0, 0, 10)
	insertTxnRow(t, pool, d, "repair")
	insertOutboxRows(t, pool, d, "repair", 2)
	wantStarted := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	mustExec(t, pool, `UPDATE hs_txn SET started_at = $2 WHERE day = $1::date`, d, wantStarted)

	beforeTxn := readTxnRows(t, pool, d)
	beforeOutbox := readOutboxRows(t, pool, d)
	if len(beforeTxn) != 1 || len(beforeOutbox) != 2 {
		t.Fatalf("setup rows: txn=%d outbox=%d", len(beforeTxn), len(beforeOutbox))
	}
	if !beforeTxn[0].StartedAt.Equal(wantStarted) {
		t.Fatalf("setup started_at = %s, want %s", beforeTxn[0].StartedAt, wantStarted)
	}

	// Plain partition creation for a day with DEFAULT rows must fail.
	if _, err := pool.Exec(ctx, `SELECT hs_ensure_partitions($1::date, 1)`, d); err == nil {
		t.Fatal("hs_ensure_partitions on a day held by the DEFAULT partition: want error, got nil")
	}
	if relationExists(t, pool, partName("hs_txn", d)) {
		t.Fatalf("partition %s unexpectedly exists before repair", partName("hs_txn", d))
	}

	res, err := j.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !contains(res.Repaired, dayKey(d)) {
		t.Fatalf("Repaired = %v, want %s", res.Repaired, dayKey(d))
	}
	if res.DefaultRows["hs_txn_default"] != 1 || res.DefaultRows["hs_outbox_default"] != 2 {
		t.Fatalf("DefaultRows = %v, want hs_txn_default=1 hs_outbox_default=2", res.DefaultRows)
	}

	for _, tbl := range []string{"hs_txn", "hs_outbox"} {
		if !relationExists(t, pool, partName(tbl, d)) {
			t.Errorf("missing repaired partition %s", partName(tbl, d))
		}
		assertAttached(t, pool, tbl, tbl+"_default", true)
	}
	n, err := j.DefaultPartitionRows(ctx)
	if err != nil {
		t.Fatalf("DefaultPartitionRows: %v", err)
	}
	if n != 0 {
		t.Fatalf("DefaultPartitionRows = %d, want 0 after repair", n)
	}

	if after := readTxnRows(t, pool, d); !reflect.DeepEqual(beforeTxn, after) {
		t.Fatalf("hs_txn rows changed by repair (including started_at):\nbefore=%+v\nafter=%+v", beforeTxn, after)
	} else if !after[0].StartedAt.Equal(wantStarted) {
		t.Fatalf("repaired started_at = %s, want %s", after[0].StartedAt, wantStarted)
	}
	if after := readOutboxRows(t, pool, d); !reflect.DeepEqual(beforeOutbox, after) {
		t.Fatalf("hs_outbox rows changed by repair:\nbefore=%+v\nafter=%+v", beforeOutbox, after)
	}

	// The commit-ticket trigger must be enabled again after the move.
	var disabled int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM pg_trigger
		WHERE tgname = 'hs_commit_ticket' AND tgenabled <> 'O'`).Scan(&disabled); err != nil {
		t.Fatalf("query pg_trigger: %v", err)
	}
	if disabled != 0 {
		t.Fatalf("%d hs_commit_ticket trigger instance(s) left disabled", disabled)
	}

	res2, err := j.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce after repair: %v", err)
	}
	if len(res2.Created) != 0 || len(res2.Failed) != 0 || len(res2.Repaired) != 0 {
		t.Fatalf("second pass not idle: %+v", res2)
	}
}

func TestJanitorRunOnce_FailingDayDoesNotStopOthers(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	base := dbToday(t, pool).AddDate(0, 0, 7)
	fake := &clock.Fake{T: base}
	j := newJanitor(t, pool, fake, 3)

	blocked := base.AddDate(0, 0, 1)
	insertTxnRow(t, pool, blocked, "blocked")
	insertOutboxRows(t, pool, blocked, "blocked", 1)
	beforeTxn := readTxnRows(t, pool, blocked)
	beforeOutbox := readOutboxRows(t, pool, blocked)

	res, err := j.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if res.Failed[dayKey(blocked)] == nil {
		t.Fatalf("Failed = %v, want an entry for %s", res.Failed, dayKey(blocked))
	}
	if len(res.Failed) != 1 {
		t.Fatalf("Failed = %v, want only %s", res.Failed, dayKey(blocked))
	}
	wantCreated := []string{
		dayKey(base),
		dayKey(base.AddDate(0, 0, 2)),
		dayKey(base.AddDate(0, 0, 3)),
	}
	if !reflect.DeepEqual(res.Created, wantCreated) {
		t.Fatalf("Created = %v, want %v", res.Created, wantCreated)
	}
	if !contains(res.Repaired, dayKey(blocked)) {
		t.Fatalf("Repaired = %v, want %s", res.Repaired, dayKey(blocked))
	}

	for i := 0; i <= 3; i++ {
		d := base.AddDate(0, 0, i)
		for _, tbl := range []string{"hs_txn", "hs_outbox"} {
			if !relationExists(t, pool, partName(tbl, d)) {
				t.Errorf("missing partition %s", partName(tbl, d))
			}
		}
	}
	if after := readTxnRows(t, pool, blocked); !reflect.DeepEqual(beforeTxn, after) {
		t.Fatalf("hs_txn row for blocked day changed:\nbefore=%+v\nafter=%+v", beforeTxn, after)
	}
	if after := readOutboxRows(t, pool, blocked); !reflect.DeepEqual(beforeOutbox, after) {
		t.Fatalf("hs_outbox row for blocked day changed:\nbefore=%+v\nafter=%+v", beforeOutbox, after)
	}
	n, err := j.DefaultPartitionRows(ctx)
	if err != nil {
		t.Fatalf("DefaultPartitionRows: %v", err)
	}
	if n != 0 {
		t.Fatalf("DefaultPartitionRows = %d, want 0", n)
	}
}

func TestJanitorRunOnce_Concurrent(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	base := dbToday(t, pool).AddDate(0, 0, 20)
	fake := &clock.Fake{T: base}
	j1 := newJanitor(t, pool, fake, 3)
	j2 := newJanitor(t, pool, fake, 3)

	start := make(chan struct{})
	type pass struct {
		res janitor.Result
		err error
	}
	results := make(chan pass, 2)
	var wg sync.WaitGroup
	for _, j := range []*janitor.Janitor{j1, j2} {
		wg.Add(1)
		go func(j *janitor.Janitor) {
			defer wg.Done()
			<-start
			res, err := j.RunOnce(ctx)
			results <- pass{res: res, err: err}
		}(j)
	}
	close(start)
	wg.Wait()
	close(results)

	created := make(map[string]int)
	for p := range results {
		if p.err != nil {
			t.Fatalf("concurrent RunOnce: %v", p.err)
		}
		if len(p.res.Failed) != 0 {
			t.Fatalf("concurrent RunOnce Failed = %v", p.res.Failed)
		}
		for _, d := range p.res.Created {
			created[d]++
		}
	}
	for i := 0; i <= 3; i++ {
		d := dayKey(base.AddDate(0, 0, i))
		if created[d] != 1 {
			t.Errorf("day %s created %d times, want 1 (all=%v)", d, created[d], created)
		}
	}
	if len(created) != 4 {
		t.Errorf("created days = %v, want 4 distinct", created)
	}
	cnt, err := j1.PartitionCount(ctx)
	if err != nil {
		t.Fatalf("PartitionCount: %v", err)
	}
	// After the purge only today (base) through base+3 remain attached when the
	// four empty old days are dropped. Under this +20d fake clock, the other
	// concurrent RunOnce's transactions can look like open transactions started
	// before the end of those old days, so any subset of old days may legally be
	// retained (open_transaction) by the per-day in-transaction re-check.
	if cnt < 4 || cnt > 8 {
		t.Fatalf("PartitionCount = %d, want between 4 and 8", cnt)
	}
}

func TestJanitorMetrics_DefaultRowsAndPartitionCount(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
	j := newJanitor(t, pool, fake, 3)

	n, err := j.DefaultPartitionRows(ctx)
	if err != nil {
		t.Fatalf("DefaultPartitionRows: %v", err)
	}
	if n != 0 {
		t.Fatalf("DefaultPartitionRows = %d, want 0", n)
	}
	cnt, err := j.PartitionCount(ctx)
	if err != nil {
		t.Fatalf("PartitionCount: %v", err)
	}
	if cnt != 4 {
		t.Fatalf("PartitionCount = %d, want 4", cnt)
	}

	insertTxnRow(t, pool, base.AddDate(0, 0, 30), "metrics")
	insertOutboxRows(t, pool, base.AddDate(0, 0, 31), "metrics", 1)

	n, err = j.DefaultPartitionRows(ctx)
	if err != nil {
		t.Fatalf("DefaultPartitionRows after default insert: %v", err)
	}
	if n != 2 {
		t.Fatalf("DefaultPartitionRows = %d, want 2", n)
	}
	cnt, err = j.PartitionCount(ctx)
	if err != nil {
		t.Fatalf("PartitionCount after default insert: %v", err)
	}
	if cnt != 4 {
		t.Fatalf("PartitionCount = %d, want 4 (DEFAULT not counted)", cnt)
	}

	if _, err := j.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	n, err = j.DefaultPartitionRows(ctx)
	if err != nil {
		t.Fatalf("DefaultPartitionRows after repair: %v", err)
	}
	if n != 0 {
		t.Fatalf("DefaultPartitionRows after repair = %d, want 0", n)
	}
	cnt, err = j.PartitionCount(ctx)
	if err != nil {
		t.Fatalf("PartitionCount after repair: %v", err)
	}
	if cnt != 6 {
		t.Fatalf("PartitionCount after repair = %d, want 6", cnt)
	}
}

type cancelAfterSleeper struct {
	c      *clock.Fake
	cancel context.CancelFunc
	calls  int
}

func (s *cancelAfterSleeper) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := (clock.FakeSleeper{C: s.c}).Sleep(ctx, d); err != nil {
		return err
	}
	s.calls++
	s.cancel()
	return nil
}

func TestJanitorRun_ReturnsNilOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pool := testutil.NewMigratedDB(t, "hub")
	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
	sleeper := &cancelAfterSleeper{c: fake, cancel: cancel}
	j, err := janitor.New(janitor.Options{
		Pool:       pool,
		Clock:      fake,
		Logger:     discardLogger(),
		Interval:   5 * time.Minute,
		Sleeper:    sleeper,
		LocalGroup: "hub",
	})
	if err != nil {
		t.Fatalf("janitor.New: %v", err)
	}
	if err := j.Run(ctx); err != nil {
		t.Fatalf("Run returned %v, want nil on context cancel", err)
	}
	if sleeper.calls == 0 {
		t.Fatal("Run never slept; expected a FakeSleeper-driven loop")
	}
	if got := fake.Now().Sub(base); got < 5*time.Minute {
		t.Fatalf("fake clock advanced %v, want at least 5m", got)
	}
}
