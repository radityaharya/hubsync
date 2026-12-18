//go:build integration

package janitor_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/janitor"
	"hubsync/internal/testutil"
)

func concConnect(t *testing.T, ctx context.Context, dsn string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func setupConcTable(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	mustExec(t, pool, `CREATE TABLE public.conc_items (id bigint PRIMARY KEY, v text)`)
	mustExec(t, pool, `CREATE TRIGGER hs_cap_conc
		AFTER INSERT ON public.conc_items
		FOR EACH ROW EXECUTE FUNCTION hs_capture_row('conc', 'id')`)
}

// concSeedDefaultDay inserts n committed hs_txn/hs_outbox pairs for day into
// the DEFAULT partitions, with explicit commit_no and row_count. The trigger
// is disabled only for this setup transaction so the trigger does not overwrite
// the explicit values; it is enabled again before commit.
func concSeedDefaultDay(t *testing.T, ctx context.Context, pool *pgxpool.Pool, day time.Time, n int) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed: %v", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, `ALTER TABLE hs_txn DISABLE TRIGGER hs_commit_ticket`); err != nil {
		t.Fatalf("disable trigger for seed: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_txn (day, txid, channel, commit_no, row_count)
		SELECT $1::date, (900000000 + g)::text::xid8, 'repair', $2::bigint + g, 1
		FROM generate_series(1, $3::int) g`, day, 1000000, n); err != nil {
		t.Fatalf("seed hs_txn: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_outbox (day, txid, channel, origin, table_name, op, pk, row_data)
		SELECT $1::date, (900000000 + g)::text::xid8, 'repair', 'hub', 'public.items', 'I',
		       jsonb_build_object('id', g), jsonb_build_object('id', g, 'v', g)
		FROM generate_series(1, $2::int) g`, day, n); err != nil {
		t.Fatalf("seed hs_outbox: %v", err)
	}
	if _, err := tx.Exec(ctx, `ALTER TABLE hs_txn ENABLE ALWAYS TRIGGER hs_commit_ticket`); err != nil {
		t.Fatalf("enable trigger after seed: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed: %v", err)
	}
}

func concTriggerEnabled(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	rows, err := pool.Query(ctx, `
		SELECT c.relname, t.tgenabled
		FROM pg_trigger t
		JOIN pg_class c ON c.oid = t.tgrelid
		WHERE t.tgname = 'hs_commit_ticket'`)
	if err != nil {
		t.Fatalf("query trigger states: %v", err)
	}
	defer rows.Close()
	states := make(map[string]string)
	for rows.Next() {
		var rel, state string
		if err := rows.Scan(&rel, &state); err != nil {
			t.Fatalf("scan trigger state: %v", err)
		}
		states[rel] = state
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows trigger states: %v", err)
	}

	partRows, err := pool.Query(ctx, `
		SELECT c.relname
		FROM pg_partition_tree('hs_txn'::regclass) pt
		JOIN pg_class c ON c.oid = pt.relid`)
	if err != nil {
		t.Fatalf("query partition tree: %v", err)
	}
	defer partRows.Close()
	var rels []string
	for partRows.Next() {
		var rel string
		if err := partRows.Scan(&rel); err != nil {
			t.Fatalf("scan partition tree: %v", err)
		}
		rels = append(rels, rel)
	}
	if err := partRows.Err(); err != nil {
		t.Fatalf("rows partition tree: %v", err)
	}
	for _, rel := range rels {
		state, ok := states[rel]
		if !ok {
			t.Errorf("%s has no hs_commit_ticket trigger", rel)
			continue
		}
		if state != "A" {
			t.Errorf("%s hs_commit_ticket tgenabled = %q, want A", rel, state)
		}
	}
	for rel, state := range states {
		if state != "A" {
			t.Errorf("hs_commit_ticket on %s tgenabled = %q, want A", rel, state)
		}
	}
}

func concAssertTxnRowsEqual(t *testing.T, before, after []txnRow) {
	t.Helper()
	if len(before) != len(after) {
		t.Fatalf("hs_txn row count changed: before=%d after=%d", len(before), len(after))
	}
	for i := range before {
		if before[i] != after[i] {
			t.Fatalf("hs_txn row %d changed: before=%+v after=%+v", i, before[i], after[i])
		}
	}
}

func concAssertOutboxRowsEqual(t *testing.T, before, after []outboxRow) {
	t.Helper()
	if len(before) != len(after) {
		t.Fatalf("hs_outbox row count changed: before=%d after=%d", len(before), len(after))
	}
	for i := range before {
		if before[i] != after[i] {
			t.Fatalf("hs_outbox row %d changed: before=%+v after=%+v", i, before[i], after[i])
		}
	}
}

func concWrapErr(op string, err error) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return fmt.Errorf("%s: %w [code=%s detail=%s where=%s]", op, err, pgErr.Code, pgErr.Detail, pgErr.Where)
	}
	return fmt.Errorf("%s: %w", op, err)
}

func concCaptureTxn(ctx context.Context, conn *pgx.Conn, id int64) (string, error) {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return "", fmt.Errorf("begin: %w", err)
	}
	done := false
	defer func() {
		if !done {
			_ = tx.Rollback(context.Background())
		}
	}()
	if _, err := tx.Exec(ctx, `INSERT INTO public.conc_items (id, v) VALUES ($1, 'v')`, id); err != nil {
		return "", fmt.Errorf("insert: %w", err)
	}
	var txid string
	if err := tx.QueryRow(ctx, `SELECT pg_current_xact_id()::text`).Scan(&txid); err != nil {
		return "", fmt.Errorf("query txid: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return txid, fmt.Errorf("commit: %w", err)
	}
	done = true
	return txid, nil
}

func concCommitNo(t *testing.T, ctx context.Context, pool *pgxpool.Pool, txid, channel string) sql.NullInt64 {
	t.Helper()
	var cn sql.NullInt64
	if err := pool.QueryRow(ctx, `
		SELECT commit_no FROM hs_txn
		WHERE txid = $1::xid8 AND channel = $2`, txid, channel).Scan(&cn); err != nil {
		t.Fatalf("query commit_no for txid %s: %v", txid, err)
	}
	return cn
}

func concWaitForLockWaiter(t *testing.T, ctx context.Context, pool *pgxpool.Pool, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_locks WHERE NOT granted`).Scan(&n); err != nil {
			t.Fatalf("query pg_locks: %v", err)
		}
		if n > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no backend waited on a lock within %s", timeout)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func concWaitBackendGone(t *testing.T, ctx context.Context, pool *pgxpool.Pool, pid int32, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE pid = $1`, pid).Scan(&n); err != nil {
			t.Fatalf("query pg_stat_activity: %v", err)
		}
		if n == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("backend pid %d still present after %s", pid, timeout)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type concLogEntry struct {
	level slog.Level
	msg   string
	attrs map[string]string
}

type concLogHandler struct {
	mu      sync.Mutex
	entries []concLogEntry
}

func (h *concLogHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *concLogHandler) Handle(_ context.Context, r slog.Record) error {
	e := concLogEntry{level: r.Level, msg: r.Message, attrs: make(map[string]string)}
	r.Attrs(func(a slog.Attr) bool {
		e.attrs[a.Key] = a.Value.String()
		return true
	})
	h.mu.Lock()
	h.entries = append(h.entries, e)
	h.mu.Unlock()
	return nil
}

func (h *concLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *concLogHandler) WithGroup(string) slog.Handler      { return h }

func (h *concLogHandler) snapshot() []concLogEntry {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]concLogEntry, len(h.entries))
	copy(out, h.entries)
	return out
}

func TestJanitorConc_CaptureDuringRepairKeepsCommitNo(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	dsn := testutil.DSN(t, pool)
	setupConcTable(t, pool)

	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
	j := newJanitor(t, pool, fake, 3)

	day := base.AddDate(0, 0, 10)
	const seedRows = 1000
	concSeedDefaultDay(t, ctx, pool, day, seedRows)

	beforeTxn := readTxnRows(t, pool, day)
	beforeOutbox := readOutboxRows(t, pool, day)
	if len(beforeTxn) != seedRows || len(beforeOutbox) != seedRows {
		t.Fatalf("seed rows: txn=%d outbox=%d, want %d each", len(beforeTxn), len(beforeOutbox), seedRows)
	}
	for _, r := range beforeTxn {
		if !r.CommitNo.Valid || r.CommitNo.Int64 < 1000001 || r.RowCount != 1 {
			t.Fatalf("seed hs_txn row not pre-assigned as expected: %+v", r)
		}
	}

	const workers = 4
	conns := make([]*pgx.Conn, workers)
	for i := range conns {
		conns[i] = concConnect(t, ctx, dsn)
	}

	stop := make(chan struct{})
	var ready, wg sync.WaitGroup
	ready.Add(workers)
	var idSeq atomic.Int64
	var mu sync.Mutex
	var commitOrder []string
	var retryable int
	var runErrs []error
	var commitMu sync.Mutex

	for _, conn := range conns {
		wg.Add(1)
		go func(conn *pgx.Conn) {
			defer wg.Done()
			first := true
			for {
				select {
				case <-stop:
					return
				default:
				}
				id := idSeq.Add(1)
				_, err := func() (string, error) {
					tx, err := conn.Begin(ctx)
					if err != nil {
						return "", fmt.Errorf("begin: %w", err)
					}
					if _, err := tx.Exec(ctx, `INSERT INTO public.conc_items (id, v) VALUES ($1, 'v')`, id); err != nil {
						_ = tx.Rollback(context.Background())
						return "", concWrapErr("insert", err)
					}
					var txid string
					if err := tx.QueryRow(ctx, `SELECT pg_current_xact_id()::text`).Scan(&txid); err != nil {
						_ = tx.Rollback(context.Background())
						return "", concWrapErr("query txid", err)
					}
					// Serialize the commit calls so commitOrder is the observed
					// commit order; commit numbers must strictly follow it.
					commitMu.Lock()
					cerr := tx.Commit(ctx)
					if cerr == nil {
						mu.Lock()
						commitOrder = append(commitOrder, txid)
						mu.Unlock()
					}
					commitMu.Unlock()
					if cerr != nil {
						return txid, concWrapErr("commit", cerr)
					}
					return txid, nil
				}()
				if err != nil {
					var pgErr *pgconn.PgError
					if errors.As(err, &pgErr) && pgErr.Code == "55P03" {
						mu.Lock()
						retryable++
						mu.Unlock()
					} else {
						mu.Lock()
						runErrs = append(runErrs, err)
						mu.Unlock()
					}
				}
				if first {
					first = false
					ready.Done()
				}
			}
		}(conn)
	}
	ready.Wait()

	start := time.Now()
	res, err := j.RunOnce(ctx)
	repairDuration := time.Since(start)
	close(stop)
	wg.Wait()

	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if len(res.Failed) != 0 {
		t.Fatalf("RunOnce Failed = %v, want none", res.Failed)
	}
	if !contains(res.Repaired, dayKey(day)) {
		t.Fatalf("Repaired = %v, want %s", res.Repaired, dayKey(day))
	}

	mu.Lock()
	order := append([]string(nil), commitOrder...)
	timeouts := retryable
	errs := append([]error(nil), runErrs...)
	mu.Unlock()
	if len(errs) != 0 {
		t.Fatalf("captured transactions failed: %v", errs)
	}
	if len(order) == 0 {
		t.Fatal("no captured transactions committed during the test")
	}
	t.Logf("repair ran %v with %d captured commits and %d retryable lock timeouts",
		repairDuration, len(order), timeouts)

	rows, err := pool.Query(ctx, `SELECT txid::text, commit_no FROM hs_txn WHERE channel = 'conc'`)
	if err != nil {
		t.Fatalf("query captured hs_txn rows: %v", err)
	}
	defer rows.Close()
	dbRows := make(map[string]sql.NullInt64)
	for rows.Next() {
		var txid string
		var cn sql.NullInt64
		if err := rows.Scan(&txid, &cn); err != nil {
			t.Fatalf("scan captured hs_txn: %v", err)
		}
		dbRows[txid] = cn
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows captured hs_txn: %v", err)
	}
	if len(dbRows) != len(order) {
		t.Errorf("hs_txn rows for captured txns = %d, committed = %d", len(dbRows), len(order))
	}

	seen := make(map[int64]string)
	prev := int64(0)
	for i, txid := range order {
		cn, ok := dbRows[txid]
		if !ok {
			t.Errorf("commit #%d txid %s has no hs_txn row", i, txid)
			continue
		}
		if !cn.Valid {
			t.Errorf("commit #%d txid %s has NULL commit_no", i, txid)
			continue
		}
		if cn.Int64 <= 0 {
			t.Errorf("commit #%d txid %s commit_no = %d, want > 0", i, txid, cn.Int64)
		}
		if cn.Int64 <= prev {
			t.Errorf("commit #%d txid %s commit_no = %d, want > previous %d", i, txid, cn.Int64, prev)
		}
		if other, dup := seen[cn.Int64]; dup {
			t.Errorf("duplicate commit_no %d on txids %s and %s", cn.Int64, other, txid)
		}
		seen[cn.Int64] = txid
		prev = cn.Int64
	}

	if after := readTxnRows(t, pool, day); after == nil {
		t.Fatal("repaired hs_txn rows missing")
	} else {
		concAssertTxnRowsEqual(t, beforeTxn, after)
	}
	if after := readOutboxRows(t, pool, day); after == nil {
		t.Fatal("repaired hs_outbox rows missing")
	} else {
		concAssertOutboxRowsEqual(t, beforeOutbox, after)
	}

	if n, err := j.DefaultPartitionRows(ctx); err != nil {
		t.Fatalf("DefaultPartitionRows: %v", err)
	} else if n != 0 {
		t.Fatalf("DefaultPartitionRows = %d, want 0", n)
	}
	for _, tbl := range []string{"hs_txn", "hs_outbox"} {
		if !relationExists(t, pool, partName(tbl, day)) {
			t.Errorf("missing repaired partition %s", partName(tbl, day))
		}
		assertAttached(t, pool, tbl, tbl+"_default", true)
	}
	concTriggerEnabled(t, ctx, pool)
}

// concSeedDefaultDayLive inserts n hs_outbox rows before hs_txn rows for day
// into the DEFAULT partitions. Taking hs_outbox before hs_txn matches the lock
// order of a capture transaction, so seeding can run alongside live captures.
func concSeedDefaultDayLive(t *testing.T, ctx context.Context, pool *pgxpool.Pool, day time.Time, n int) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin live seed: %v", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_outbox (day, txid, channel, origin, table_name, op, pk, row_data)
		SELECT $1::date, (800000000 + g)::text::xid8, 'repair', 'hub', 'public.items', 'I',
		       jsonb_build_object('id', g), jsonb_build_object('id', g, 'v', g)
		FROM generate_series(1, $2::int) g`, day, n); err != nil {
		t.Fatalf("live seed hs_outbox: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_txn (day, txid, channel)
		SELECT $1::date, (800000000 + g)::text::xid8, 'repair'
		FROM generate_series(1, $2::int) g`, day, n); err != nil {
		t.Fatalf("live seed hs_txn: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit live seed: %v", err)
	}
}

func concPgCode(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

func TestJanitorConc_NoDeadlockUnderRepeatedRepair(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	dsn := testutil.DSN(t, pool)
	setupConcTable(t, pool)

	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
	j := newJanitor(t, pool, fake, 3)

	const workers = 8
	conns := make([]*pgx.Conn, workers)
	for i := range conns {
		conns[i] = concConnect(t, ctx, dsn)
	}

	stop := make(chan struct{})
	var ready, wg sync.WaitGroup
	ready.Add(workers)
	var idSeq atomic.Int64
	var mu sync.Mutex
	var deadlocks, unexpected []error
	var commitCount int

	recordErr := func(op string, err error) {
		if err == nil {
			return
		}
		wrapped := concWrapErr(op, err)
		code := concPgCode(err)
		mu.Lock()
		defer mu.Unlock()
		if code == "40P01" {
			deadlocks = append(deadlocks, wrapped)
		} else if code != "55P03" {
			unexpected = append(unexpected, wrapped)
		}
	}

	for _, conn := range conns {
		wg.Add(1)
		go func(conn *pgx.Conn) {
			defer wg.Done()
			first := true
			for {
				select {
				case <-stop:
					return
				default:
				}
				id := idSeq.Add(1)
				err := func() error {
					tx, err := conn.Begin(ctx)
					if err != nil {
						return fmt.Errorf("begin: %w", err)
					}
					if _, err := tx.Exec(ctx, `INSERT INTO public.conc_items (id, v) VALUES ($1, 'v')`, id); err != nil {
						_ = tx.Rollback(context.Background())
						return fmt.Errorf("insert: %w", err)
					}
					if err := tx.Commit(ctx); err != nil {
						return fmt.Errorf("commit: %w", err)
					}
					mu.Lock()
					commitCount++
					mu.Unlock()
					return nil
				}()
				if err != nil {
					recordErr("capture txn", err)
				}
				if first {
					first = false
					ready.Done()
				}
			}
		}(conn)
	}
	ready.Wait()

	deadline := time.Now().Add(5 * time.Second)
	iterations := 0
	for i := 0; ; i++ {
		if time.Now().After(deadline) {
			break
		}
		day := base.AddDate(0, 0, 10+i)
		concSeedDefaultDayLive(t, ctx, pool, day, 50)
		res, err := j.RunOnce(ctx)
		iterations++
		if err != nil {
			recordErr("RunOnce", err)
		}
		for key, ferr := range res.Failed {
			if concPgCode(ferr) == "55P03" {
				continue
			}
			recordErr("repair day "+key, ferr)
		}
	}
	close(stop)
	wg.Wait()

	mu.Lock()
	dls := append([]error(nil), deadlocks...)
	unexp := append([]error(nil), unexpected...)
	commits := commitCount
	mu.Unlock()
	if len(dls) != 0 {
		t.Errorf("got %d 40P01 deadlock errors: %v", len(dls), dls)
	}
	if len(unexp) != 0 {
		t.Errorf("capture/repair errors other than 55P03 lock_timeout: %v", unexp)
	}
	t.Logf("%d repair iterations and %d capture commits in 5s", iterations, commits)
	if commits == 0 {
		t.Fatal("no capture transaction committed during the test")
	}
}

func TestJanitorConc_LockTimeoutBoundsStall(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	dsn := testutil.DSN(t, pool)
	setupConcTable(t, pool)

	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
	day := base.AddDate(0, 0, 10)
	const seedRows = 5
	concSeedDefaultDay(t, ctx, pool, day, seedRows)
	beforeTxn := readTxnRows(t, pool, day)
	beforeOutbox := readOutboxRows(t, pool, day)
	wantDefault := int64(len(beforeTxn) + len(beforeOutbox))

	logh := &concLogHandler{}
	j, err := janitor.New(janitor.Options{
		Pool:       pool,
		Clock:      fake,
		Logger:     slog.New(logh),
		DaysAhead:  3,
		LocalGroup: "hub",
	})
	if err != nil {
		t.Fatalf("janitor.New: %v", err)
	}

	// A holds an open capture transaction with an hs_txn row for today.
	connA := concConnect(t, ctx, dsn)
	txA, err := connA.Begin(ctx)
	if err != nil {
		t.Fatalf("begin A: %v", err)
	}
	if _, err := txA.Exec(ctx, `INSERT INTO public.conc_items (id, v) VALUES (1, 'held')`); err != nil {
		t.Fatalf("A capture insert: %v", err)
	}
	var txidA string
	if err := txA.QueryRow(ctx, `SELECT pg_current_xact_id()::text`).Scan(&txidA); err != nil {
		t.Fatalf("A query txid: %v", err)
	}

	type runOut struct {
		res janitor.Result
		err error
		dur time.Duration
	}
	runCh := make(chan runOut, 1)
	runStart := time.Now()
	go func() {
		res, err := j.RunOnce(ctx)
		runCh <- runOut{res: res, err: err, dur: time.Since(runStart)}
	}()

	concWaitForLockWaiter(t, ctx, pool, 1500*time.Millisecond)

	// A capture INSERT issued while the janitor is waiting on A's lock queues
	// behind the janitor and must not be delayed beyond the lock timeout.
	connC := concConnect(t, ctx, dsn)
	txC, err := connC.Begin(ctx)
	if err != nil {
		t.Fatalf("begin C: %v", err)
	}
	insStart := time.Now()
	if _, err := txC.Exec(ctx, `INSERT INTO public.conc_items (id, v) VALUES (2, 'measured')`); err != nil {
		t.Fatalf("C capture insert: %v", err)
	}
	insDelay := time.Since(insStart)
	var txidC string
	if err := txC.QueryRow(ctx, `SELECT pg_current_xact_id()::text`).Scan(&txidC); err != nil {
		t.Fatalf("C query txid: %v", err)
	}
	if err := txC.Commit(ctx); err != nil {
		t.Fatalf("C commit: %v", err)
	}
	commitDelay := time.Since(insStart)
	t.Logf("capture INSERT while janitor waited on lock: %v (through commit %v)", insDelay, commitDelay)
	if insDelay > 6*time.Second {
		t.Errorf("capture INSERT delayed %v, want < 6s", insDelay)
	}
	if commitDelay > 6*time.Second {
		t.Errorf("capture transaction delayed %v, want < 6s", commitDelay)
	}

	out := <-runCh
	if out.err != nil {
		t.Fatalf("RunOnce: %v", out.err)
	}
	t.Logf("RunOnce with held capture transaction returned in %v", out.dur)
	if out.dur > 6*time.Second {
		t.Errorf("RunOnce took %v, want < 6s", out.dur)
	}
	if out.res.Failed[dayKey(day)] == nil {
		t.Fatalf("Failed = %v, want entry for %s", out.res.Failed, dayKey(day))
	}
	var pgErr *pgconn.PgError
	if !errors.As(out.res.Failed[dayKey(day)], &pgErr) || pgErr.Code != "55P03" {
		t.Errorf("Failed[%s] = %v, want SQLSTATE 55P03 lock_timeout", dayKey(day), out.res.Failed[dayKey(day)])
	}
	if contains(out.res.Repaired, dayKey(day)) {
		t.Errorf("Repaired = %v, want no %s", out.res.Repaired, dayKey(day))
	}

	foundWarn := false
	for _, e := range logh.snapshot() {
		if e.level == slog.LevelWarn && strings.Contains(e.msg, "hit lock timeout") {
			foundWarn = true
			break
		}
	}
	if !foundWarn {
		t.Errorf("no warning log about lock timeout; entries=%+v", logh.snapshot())
	}

	// State must be intact after the failed repair.
	concTriggerEnabled(t, ctx, pool)
	concAssertTxnRowsEqual(t, beforeTxn, readTxnRows(t, pool, day))
	concAssertOutboxRowsEqual(t, beforeOutbox, readOutboxRows(t, pool, day))
	if !relationExists(t, pool, "hs_txn_default") || !relationExists(t, pool, "hs_outbox_default") {
		t.Fatal("default partitions missing after failed repair")
	}
	assertAttached(t, pool, "hs_txn", "hs_txn_default", true)
	assertAttached(t, pool, "hs_outbox", "hs_outbox_default", true)
	for _, tbl := range []string{"hs_txn", "hs_outbox"} {
		if relationExists(t, pool, partName(tbl, day)) {
			t.Errorf("partial partition %s left after failed repair", partName(tbl, day))
		}
	}
	if n, err := j.DefaultPartitionRows(ctx); err != nil {
		t.Fatalf("DefaultPartitionRows: %v", err)
	} else if n != wantDefault {
		t.Fatalf("DefaultPartitionRows = %d, want %d", n, wantDefault)
	}

	// Now release A and let the next pass repair the day.
	if err := txA.Commit(ctx); err != nil {
		t.Fatalf("commit A: %v", err)
	}
	if cn := concCommitNo(t, ctx, pool, txidA, "conc"); !cn.Valid || cn.Int64 <= 0 {
		t.Fatalf("held capture txn commit_no = %v valid=%v, want non-NULL > 0", cn.Int64, cn.Valid)
	}
	if cn := concCommitNo(t, ctx, pool, txidC, "conc"); !cn.Valid || cn.Int64 <= 0 {
		t.Fatalf("delayed capture txn commit_no = %v valid=%v, want non-NULL > 0", cn.Int64, cn.Valid)
	}

	res2, err := j.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce after releasing A: %v", err)
	}
	if len(res2.Failed) != 0 {
		t.Fatalf("RunOnce after releasing A Failed = %v, want none", res2.Failed)
	}
	if !contains(res2.Repaired, dayKey(day)) {
		t.Fatalf("Repaired = %v, want %s", res2.Repaired, dayKey(day))
	}
	concAssertTxnRowsEqual(t, beforeTxn, readTxnRows(t, pool, day))
	concAssertOutboxRowsEqual(t, beforeOutbox, readOutboxRows(t, pool, day))
	if n, err := j.DefaultPartitionRows(ctx); err != nil {
		t.Fatalf("DefaultPartitionRows after repair: %v", err)
	} else if n != 0 {
		t.Fatalf("DefaultPartitionRows after repair = %d, want 0", n)
	}
	for _, tbl := range []string{"hs_txn", "hs_outbox"} {
		if !relationExists(t, pool, partName(tbl, day)) {
			t.Errorf("missing repaired partition %s", partName(tbl, day))
		}
		assertAttached(t, pool, tbl, tbl+"_default", true)
	}
	concTriggerEnabled(t, ctx, pool)
}

func TestJanitorConc_CrashMidRepairRollsBack(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	dsn := testutil.DSN(t, pool)
	setupConcTable(t, pool)

	connJ := concConnect(t, ctx, dsn)
	txJ, err := connJ.Begin(ctx)
	if err != nil {
		t.Fatalf("begin J: %v", err)
	}
	var pid int32
	if err := connJ.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
		t.Fatalf("J backend pid: %v", err)
	}
	if _, err := txJ.Exec(ctx, `ALTER TABLE hs_txn DISABLE TRIGGER hs_commit_ticket`); err != nil {
		t.Fatalf("J disable trigger: %v", err)
	}
	var innerState string
	if err := connJ.QueryRow(ctx, `
		SELECT tgenabled FROM pg_trigger
		WHERE tgname = 'hs_commit_ticket' AND tgrelid = 'hs_txn'::regclass`).Scan(&innerState); err != nil {
		t.Fatalf("J query trigger state: %v", err)
	}
	if innerState == "O" {
		t.Fatalf("trigger inside J is %q, want disabled", innerState)
	}

	var terminated bool
	if err := pool.QueryRow(ctx, `SELECT pg_terminate_backend($1)`, pid).Scan(&terminated); err != nil {
		t.Fatalf("terminate backend: %v", err)
	}
	if !terminated {
		t.Fatalf("pg_terminate_backend(%d) returned false", pid)
	}
	concWaitBackendGone(t, ctx, pool, pid, 5*time.Second)

	// The catalog change was transactional and must be gone with the backend.
	concTriggerEnabled(t, ctx, pool)

	connN := concConnect(t, ctx, dsn)
	txid, err := concCaptureTxn(ctx, connN, 1)
	if err != nil {
		t.Fatalf("captured txn after crash: %v", err)
	}
	if cn := concCommitNo(t, ctx, pool, txid, "conc"); !cn.Valid || cn.Int64 <= 0 {
		t.Fatalf("commit_no after crash = %v valid=%v, want non-NULL > 0", cn.Int64, cn.Valid)
	}
}

func TestJanitorConc_OtherSessionsStillGetTicketsWhileDisabledInsideTx(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	dsn := testutil.DSN(t, pool)
	setupConcTable(t, pool)

	connJ := concConnect(t, ctx, dsn)
	txJ, err := connJ.Begin(ctx)
	if err != nil {
		t.Fatalf("begin J: %v", err)
	}
	var pidJ int32
	if err := connJ.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pidJ); err != nil {
		t.Fatalf("J backend pid: %v", err)
	}
	if _, err := txJ.Exec(ctx, `ALTER TABLE hs_txn DISABLE TRIGGER hs_commit_ticket`); err != nil {
		t.Fatalf("J disable trigger: %v", err)
	}

	connC := concConnect(t, ctx, dsn)
	var pidC int32
	if err := connC.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pidC); err != nil {
		t.Fatalf("C backend pid: %v", err)
	}
	type cResult struct {
		txid string
		err  error
	}
	done := make(chan cResult, 1)
	go func() {
		txid, err := concCaptureTxn(ctx, connC, 1)
		done <- cResult{txid: txid, err: err}
	}()

	var captured cResult
	early := false
	select {
	case captured = <-done:
		early = true
	default:
	}
	if !early {
		deadline := time.Now().Add(3 * time.Second)
		for {
			select {
			case captured = <-done:
				early = true
			default:
			}
			if early {
				break
			}
			var waitType sql.NullString
			if err := pool.QueryRow(ctx, `
				SELECT wait_event_type FROM pg_stat_activity WHERE pid = $1`, pidC).Scan(&waitType); err != nil {
				t.Fatalf("query C wait_event_type: %v", err)
			}
			if waitType.Valid && waitType.String == "Lock" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("capture session %d neither blocked on J nor committed (wait_event_type=%v)", pidC, waitType)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	if early {
		// C completed while J was still open: it must have a commit_no, and
		// J can now be rolled back.
		if err := txJ.Rollback(ctx); err != nil {
			t.Fatalf("rollback J: %v", err)
		}
	} else {
		// C was blocked on J's lock. Release J and require C to complete.
		if err := txJ.Rollback(ctx); err != nil {
			t.Fatalf("rollback J: %v", err)
		}
		select {
		case captured = <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("capture session did not finish after J rolled back")
		}
	}
	if captured.err != nil {
		t.Fatalf("capture txn on C: %v", captured.err)
	}
	cn := concCommitNo(t, ctx, pool, captured.txid, "conc")
	if !cn.Valid || cn.Int64 <= 0 {
		t.Fatalf("capture txn commit_no = %v valid=%v, want non-NULL > 0", cn.Int64, cn.Valid)
	}
	var nullCount int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM hs_txn WHERE channel = 'conc' AND commit_no IS NULL`).Scan(&nullCount); err != nil {
		t.Fatalf("count NULL commit_no: %v", err)
	}
	if nullCount != 0 {
		t.Fatalf("%d captured hs_txn row(s) have NULL commit_no", nullCount)
	}
	concTriggerEnabled(t, ctx, pool)
}
