//go:build integration

package janitor_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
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

func purgeEnsureDay(t *testing.T, ctx context.Context, pool *pgxpool.Pool, day time.Time) {
	t.Helper()
	mustExec(t, pool, `SELECT hs_ensure_partitions($1::date, 1)`, day)
}

func purgeSeedDay(t *testing.T, ctx context.Context, pool *pgxpool.Pool, day time.Time, channel string, commitNo int64, rows int) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin purge seed: %v", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', $1, true)`,
		strconv.FormatInt(commitNo, 10)); err != nil {
		t.Fatalf("set commit_no: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.rows_' || $1, $2, true)`,
		channel, strconv.Itoa(rows)); err != nil {
		t.Fatalf("set rows: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_outbox (day, channel, origin, table_name, op, pk, row_data)
		SELECT $1::date, $2, 'hub', 'public.items', 'I',
		       jsonb_build_object('id', g), jsonb_build_object('id', g, 'v', g)
		FROM generate_series(1, $3::int) g`, day, channel, rows); err != nil {
		t.Fatalf("seed hs_outbox: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_txn (day, channel, row_count) VALUES ($1::date, $2, $3)`,
		day, channel, rows); err != nil {
		t.Fatalf("seed hs_txn: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit purge seed: %v", err)
	}
}

func purgeAddPeer(t *testing.T, ctx context.Context, pool *pgxpool.Pool, nodeID, group, status string, lastSeen *time.Time) {
	t.Helper()
	mustExec(t, pool, `
		INSERT INTO hs_node (node_id, node_group, status, last_seen)
		VALUES ($1, $2, $3, $4)`, nodeID, group, status, lastSeen)
}

func purgeSetCursor(t *testing.T, ctx context.Context, pool *pgxpool.Pool, peer, channel string, ackedNo int64) {
	t.Helper()
	mustExec(t, pool, `
		INSERT INTO hs_cursor (peer, channel, acked_no)
		VALUES ($1, $2, $3)
		ON CONFLICT (peer, channel) DO UPDATE SET acked_no = EXCLUDED.acked_no`,
		peer, channel, ackedNo)
}

func purgeCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sql string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", sql, err)
	}
	return n
}

func purgeParentRows(t *testing.T, ctx context.Context, pool *pgxpool.Pool, table string, day time.Time) int64 {
	t.Helper()
	return purgeCount(t, ctx, pool, "SELECT count(*) FROM "+table+" WHERE day = $1::date", day)
}

func TestTOPS2_PartitionKeptUntilOpenTxnAndUnackedPeerClear(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	base := dbToday(t, pool)
	// Put the injected clock a few days ahead so a transaction opened now has
	// xact_start before the end of the target day D.
	fake := &clock.Fake{T: base.AddDate(0, 0, 3)}
	j := newJanitor(t, pool, fake, 3)

	day := base // at least one full UTC day before the fake clock's today
	purgeEnsureDay(t, ctx, pool, day)
	purgeSeedDay(t, ctx, pool, day, "trading", 10, 2)

	seen := fake.Now()
	purgeAddPeer(t, ctx, pool, "store1", "store", "active", &seen)
	purgeSetCursor(t, ctx, pool, "store1", "trading", 5)

	dsn := testutil.DSN(t, pool)
	conn := concConnect(t, ctx, dsn)
	if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
		t.Fatalf("begin old txn: %v", err)
	}
	var xid int64
	if err := conn.QueryRow(ctx, "SELECT txid_current()").Scan(&xid); err != nil {
		t.Fatalf("txid_current: %v", err)
	}

	dropped1, retained1, err := j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions with open txn: %v", err)
	}
	if contains(dropped1, dayKey(day)) {
		t.Fatalf("day %s dropped with open transaction", dayKey(day))
	}
	if got := retained1[dayKey(day)]; got != "open_transaction" {
		t.Fatalf("Retained[%s] = %q, want open_transaction", dayKey(day), got)
	}

	if _, err := conn.Exec(ctx, "ROLLBACK"); err != nil {
		t.Fatalf("rollback old txn: %v", err)
	}

	dropped2, retained2, err := j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions after closing txn: %v", err)
	}
	if contains(dropped2, dayKey(day)) {
		t.Fatalf("day %s dropped with unacked peer", dayKey(day))
	}
	if got := retained2[dayKey(day)]; got != "unacked:trading:store1" {
		t.Fatalf("Retained[%s] = %q, want unacked:trading:store1", dayKey(day), got)
	}

	purgeSetCursor(t, ctx, pool, "store1", "trading", 10)
	dropped3, retained3, err := j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions after ack: %v", err)
	}
	if !contains(dropped3, dayKey(day)) {
		t.Fatalf("Dropped = %v, want %s", dropped3, dayKey(day))
	}
	if reason, ok := retained3[dayKey(day)]; ok {
		t.Fatalf("dropped day %s still in Retained with %q", dayKey(day), reason)
	}

	for _, tbl := range []string{"hs_txn", "hs_outbox"} {
		if relationExists(t, pool, partName(tbl, day)) {
			t.Errorf("partition %s still exists after drop", partName(tbl, day))
		}
		if n := purgeParentRows(t, ctx, pool, tbl, day); n != 0 {
			t.Errorf("orphan rows in %s for %s: %d", tbl, dayKey(day), n)
		}
	}
	for _, tbl := range []string{"hs_txn", "hs_outbox"} {
		if !relationExists(t, pool, tbl+"_default") {
			t.Errorf("default partition %s_default missing", tbl)
		}
		assertAttached(t, pool, tbl, tbl+"_default", true)
	}
}

func TestTOPS1_OfflineSpokeExcludedAndMarkedNeedsLoad(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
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

	day := base.AddDate(0, 0, -2)
	purgeEnsureDay(t, ctx, pool, day)
	purgeSeedDay(t, ctx, pool, day, "trading", 10, 1)

	oldSeen := base.AddDate(0, 0, -8)
	purgeAddPeer(t, ctx, pool, "store1", "store", "active", &oldSeen)
	purgeSetCursor(t, ctx, pool, "store1", "trading", 0)

	// The hub's own row and a recently registered node with NULL last_seen
	// must be left alone.
	mustExec(t, pool, `
		INSERT INTO hs_node (node_id, node_group, status, last_seen)
		VALUES ('hub', 'hub', 'active', $1)`, oldSeen)
	mustExec(t, pool, `
		INSERT INTO hs_node (node_id, node_group, status, last_seen, created_at)
		VALUES ('store-new', 'store', 'active', NULL, $1)`, base)
	purgeSetCursor(t, ctx, pool, "store-new", "trading", 10)

	_, retained0, err := j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions before offline mark: %v", err)
	}
	if got := retained0[dayKey(day)]; got != "unacked:trading:store1" {
		t.Fatalf("Retained[%s] = %q, want unacked:trading:store1", dayKey(day), got)
	}

	nodes, err := j.MarkOfflineNodes(ctx)
	if err != nil {
		t.Fatalf("MarkOfflineNodes: %v", err)
	}
	if len(nodes) != 1 || nodes[0] != "store1" {
		t.Fatalf("MarkOfflineNodes = %v, want [store1]", nodes)
	}
	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM hs_node WHERE node_id = 'store1'`).Scan(&status); err != nil {
		t.Fatalf("query store1 status: %v", err)
	}
	if status != "needs_load" {
		t.Fatalf("store1 status = %q, want needs_load", status)
	}
	for _, id := range []string{"hub", "store-new"} {
		if err := pool.QueryRow(ctx, `SELECT status FROM hs_node WHERE node_id = $1`, id).Scan(&status); err != nil {
			t.Fatalf("query %s status: %v", id, err)
		}
		if status != "active" {
			t.Errorf("%s status = %q, want active", id, status)
		}
	}
	foundWarn := false
	for _, e := range logh.snapshot() {
		if e.level == slog.LevelWarn && e.attrs["node_id"] == "store1" {
			foundWarn = true
			break
		}
	}
	if !foundWarn {
		t.Errorf("no WARN log with node_id=store1; entries=%+v", logh.snapshot())
	}

	dropped, retained, err := j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions after offline mark: %v", err)
	}
	if !contains(dropped, dayKey(day)) {
		t.Fatalf("Dropped = %v, want %s", dropped, dayKey(day))
	}
	if reason, ok := retained[dayKey(day)]; ok {
		t.Fatalf("dropped day %s still in Retained with %q", dayKey(day), reason)
	}
}

func TestPurge_NewPeerWithoutCursorHoldsDataBack(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
	j := newJanitor(t, pool, fake, 3)

	day := base.AddDate(0, 0, -2)
	purgeEnsureDay(t, ctx, pool, day)
	purgeSeedDay(t, ctx, pool, day, "trading", 10, 1)

	seen := base
	purgeAddPeer(t, ctx, pool, "store-new", "store", "active", &seen)

	dropped, retained, err := j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions with new peer: %v", err)
	}
	if contains(dropped, dayKey(day)) {
		t.Fatalf("day %s dropped while new peer has no cursor", dayKey(day))
	}
	if got := retained[dayKey(day)]; got != "unacked:trading:store-new" {
		t.Fatalf("Retained[%s] = %q, want unacked:trading:store-new", dayKey(day), got)
	}

	oldest, err := j.OldestRetainedDay(ctx)
	if err != nil {
		t.Fatalf("OldestRetainedDay: %v", err)
	}
	if oldest.UTC().Format("2006-01-02") != dayKey(day) {
		t.Fatalf("OldestRetainedDay = %v, want %s", oldest, dayKey(day))
	}

	purgeSetCursor(t, ctx, pool, "store-new", "trading", 10)
	dropped2, retained2, err := j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions after cursor: %v", err)
	}
	if !contains(dropped2, dayKey(day)) {
		t.Fatalf("Dropped = %v, want %s", dropped2, dayKey(day))
	}
	if reason, ok := retained2[dayKey(day)]; ok {
		t.Fatalf("dropped day %s still in Retained with %q", dayKey(day), reason)
	}
}

func TestPurge_PreparedTransactionBlocks(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	var maxPrepared int
	if err := pool.QueryRow(ctx, `SELECT current_setting('max_prepared_transactions')::int`).Scan(&maxPrepared); err != nil {
		t.Fatalf("max_prepared_transactions: %v", err)
	}
	if maxPrepared == 0 {
		t.Skip("max_prepared_transactions=0 on the test server; prepared path covered by TestTOPS2_DecideDrop")
	}

	base := dbToday(t, pool)
	fake := &clock.Fake{T: base.AddDate(0, 0, 3)}
	j := newJanitor(t, pool, fake, 3)

	day := base
	purgeEnsureDay(t, ctx, pool, day)
	purgeSeedDay(t, ctx, pool, day, "trading", 10, 1)
	seen := fake.Now()
	purgeAddPeer(t, ctx, pool, "store1", "store", "active", &seen)
	purgeSetCursor(t, ctx, pool, "store1", "trading", 10)

	conn := concConnect(t, ctx, testutil.DSN(t, pool))
	if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
		t.Fatalf("begin prepared txn: %v", err)
	}
	if _, err := conn.Exec(ctx, "SELECT 1"); err != nil {
		t.Fatalf("select in prepared txn: %v", err)
	}
	if _, err := conn.Exec(ctx, "PREPARE TRANSACTION 'hs_purge_prep'"); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && (pgErr.Code == "55000" || pgErr.Code == "0A000") {
			t.Skipf("PREPARE TRANSACTION not available: %v", err)
		}
		t.Fatalf("PREPARE TRANSACTION: %v", err)
	}
	t.Cleanup(func() {
		_, _ = conn.Exec(context.Background(), "ROLLBACK PREPARED 'hs_purge_prep'")
	})

	dropped, retained, err := j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions with prepared xact: %v", err)
	}
	if contains(dropped, dayKey(day)) {
		t.Fatalf("day %s dropped with prepared transaction", dayKey(day))
	}
	if got := retained[dayKey(day)]; got != "prepared_xact" {
		t.Fatalf("Retained[%s] = %q, want prepared_xact", dayKey(day), got)
	}

	if _, err := conn.Exec(ctx, "COMMIT PREPARED 'hs_purge_prep'"); err != nil {
		t.Fatalf("COMMIT PREPARED: %v", err)
	}
	dropped2, _, err := j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions after COMMIT PREPARED: %v", err)
	}
	if !contains(dropped2, dayKey(day)) {
		t.Fatalf("Dropped = %v, want %s after prepared cleared", dropped2, dayKey(day))
	}
}

func TestPurge_LockTimeoutRetainsDay(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
	j := newJanitor(t, pool, fake, 3)

	day := base.AddDate(0, 0, -2)
	purgeEnsureDay(t, ctx, pool, day)
	purgeSeedDay(t, ctx, pool, day, "trading", 10, 1)
	seen := base
	purgeAddPeer(t, ctx, pool, "store1", "store", "active", &seen)
	purgeSetCursor(t, ctx, pool, "store1", "trading", 10)

	conn := concConnect(t, ctx, testutil.DSN(t, pool))
	if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
		t.Fatalf("begin lock holder: %v", err)
	}
	t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "ROLLBACK") })
	lockSQL := fmt.Sprintf("LOCK TABLE %s IN ROW EXCLUSIVE MODE",
		pgx.Identifier{partName("hs_outbox", day)}.Sanitize())
	if _, err := conn.Exec(ctx, lockSQL); err != nil {
		t.Fatalf("%s: %v", lockSQL, err)
	}

	start := time.Now()
	dropped, retained, err := j.PurgePartitions(ctx)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("PurgePartitions with held partition lock: %v", err)
	}
	t.Logf("purge with held partition lock returned in %v", elapsed)
	if contains(dropped, dayKey(day)) {
		t.Fatalf("day %s dropped despite lock timeout", dayKey(day))
	}
	if got := retained[dayKey(day)]; got != "lock_timeout" {
		t.Fatalf("Retained[%s] = %q, want lock_timeout", dayKey(day), got)
	}
	for _, tbl := range []string{"hs_txn", "hs_outbox"} {
		if !relationExists(t, pool, partName(tbl, day)) {
			t.Errorf("partition %s missing after lock timeout", partName(tbl, day))
		}
		assertAttached(t, pool, tbl, partName(tbl, day), true)
	}
	if n := purgeParentRows(t, ctx, pool, "hs_txn", day); n != 1 {
		t.Fatalf("hs_txn rows for %s = %d, want 1", dayKey(day), n)
	}
	if n := purgeParentRows(t, ctx, pool, "hs_outbox", day); n != 1 {
		t.Fatalf("hs_outbox rows for %s = %d, want 1", dayKey(day), n)
	}

	if _, err := conn.Exec(ctx, "ROLLBACK"); err != nil {
		t.Fatalf("rollback lock holder: %v", err)
	}
	dropped2, _, err := j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions after lock release: %v", err)
	}
	if !contains(dropped2, dayKey(day)) {
		t.Fatalf("Dropped = %v, want %s after lock release", dropped2, dayKey(day))
	}
}

// purifyCreateOldDay creates and seeds one old daily partition pair using the
// same outbox-then-txn lock order as capture, so it can run beside captures.
func purifyCreateOldDay(ctx context.Context, pool *pgxpool.Pool, day time.Time) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin old day: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	d := day.Format("2006-01-02")
	next := day.AddDate(0, 0, 1).Format("2006-01-02")
	outName := partName("hs_outbox", day)
	txnName := partName("hs_txn", day)
	if _, err := tx.Exec(ctx, fmt.Sprintf(
		"CREATE TABLE %s PARTITION OF hs_outbox FOR VALUES FROM ('%s') TO ('%s')",
		pgx.Identifier{outName}.Sanitize(), d, next)); err != nil {
		return concWrapErr("create outbox partition", err)
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(
		"CREATE TABLE %s PARTITION OF hs_txn FOR VALUES FROM ('%s') TO ('%s')",
		pgx.Identifier{txnName}.Sanitize(), d, next)); err != nil {
		return concWrapErr("create txn partition", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', '1', true)`); err != nil {
		return concWrapErr("set commit_no", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.rows_purge', '1', true)`); err != nil {
		return concWrapErr("set rows", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_outbox (day, channel, origin, table_name, op, pk, row_data)
		VALUES ($1::date, 'purge', 'hub', 'public.items', 'I',
		        jsonb_build_object('id', 1), jsonb_build_object('id', 1))`, day); err != nil {
		return concWrapErr("seed outbox", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_txn (day, channel, row_count) VALUES ($1::date, 'purge', 1)`, day); err != nil {
		return concWrapErr("seed txn", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return concWrapErr("commit old day", err)
	}
	return nil
}

func TestPurge_ConcurrentCaptureNotDeadlocked(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	dsn := testutil.DSN(t, pool)
	mustExec(t, pool, `CREATE TABLE public.purge_items (id bigint PRIMARY KEY, v text)`)
	mustExec(t, pool, `CREATE TRIGGER hs_cap_purge
		AFTER INSERT ON public.purge_items
		FOR EACH ROW EXECUTE FUNCTION hs_capture_row('conc', 'id')`)

	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
	j := newJanitor(t, pool, fake, 3)
	seen := base
	purgeAddPeer(t, ctx, pool, "store1", "store", "active", &seen)
	purgeSetCursor(t, ctx, pool, "store1", "purge", 1)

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
					if _, err := tx.Exec(ctx, `INSERT INTO public.purge_items (id, v) VALUES ($1, 'v')`, id); err != nil {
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
	iterations, droppedTotal := 0, 0
	for i := 0; time.Now().Before(deadline); i++ {
		day := base.AddDate(0, 0, -2-i)
		if err := purifyCreateOldDay(ctx, pool, day); err != nil {
			recordErr("create old day", err)
			break
		}
		res, err := j.RunOnce(ctx)
		iterations++
		droppedTotal += len(res.Dropped)
		if err != nil {
			recordErr("RunOnce", err)
		}
		for key, ferr := range res.Failed {
			if concPgCode(ferr) == "55P03" {
				continue
			}
			recordErr("RunOnce day "+key, ferr)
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
		t.Errorf("errors other than 55P03 lock_timeout: %v", unexp)
	}
	if commits == 0 {
		t.Fatal("no capture transaction committed during the test")
	}
	if iterations == 0 || droppedTotal == 0 {
		t.Fatalf("purge did not drop any old day during the test (iterations=%d dropped=%d)",
			iterations, droppedTotal)
	}
	t.Logf("%d purge iterations, %d days dropped and %d capture commits in 5s",
		iterations, droppedTotal, commits)
}

func TestCleanupBatches_ChunksAndRetention(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
	j := newJanitor(t, pool, fake, 3)

	oldAcked := base.AddDate(0, 0, -8)
	recent := base.AddDate(0, 0, -1)
	mustExec(t, pool, `
		INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no,
		                      txn_count, row_count, status, acked_at, created_at)
		SELECT gen_random_uuid(), 'store1', 'trading', g, g, 1, 1, 'acked', $1, $1
		FROM generate_series(1, 25000) g`, oldAcked)
	mustExec(t, pool, `
		INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no,
		                      txn_count, row_count, status, acked_at, created_at)
		VALUES (gen_random_uuid(), 'sent-peer', 'trading', 1, 1, 1, 1, 'sent', NULL, $1),
		       (gen_random_uuid(), 'failed-peer', 'trading', 1, 1, 1, 1, 'failed', $1, $1),
		       (gen_random_uuid(), 'ready-peer', 'trading', 1, 1, 1, 1, 'ready', NULL, $1),
		       (gen_random_uuid(), 'recent-peer', 'trading', 1, 1, 1, 1, 'acked', $2, $2),
		       (gen_random_uuid(), 'null-ack-peer', 'trading', 1, 1, 1, 1, 'acked', NULL, $1)`,
		oldAcked, recent)
	mustExec(t, pool, `
		INSERT INTO hs_applied_batch (peer, batch_id, applied_at)
		SELECT 'store1', gen_random_uuid(), $1
		FROM generate_series(1, 12000) g`, base.AddDate(0, 0, -40))
	mustExec(t, pool, `
		INSERT INTO hs_applied_batch (peer, batch_id, applied_at)
		VALUES ('store1', gen_random_uuid(), $1)`, recent)

	// Record the row count of each DELETE statement to prove chunking.
	mustExec(t, pool, `CREATE TABLE purge_delete_log (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, tbl text, n bigint)`)
	mustExec(t, pool, `
		CREATE FUNCTION purge_log_delete() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
		  INSERT INTO purge_delete_log (tbl, n)
		  SELECT TG_TABLE_NAME, count(*) FROM old_rows;
		  RETURN NULL;
		END $$`)
	mustExec(t, pool, `
		CREATE TRIGGER purge_log_batch AFTER DELETE ON hs_batch
		REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION purge_log_delete()`)
	mustExec(t, pool, `
		CREATE TRIGGER purge_log_applied AFTER DELETE ON hs_applied_batch
		REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION purge_log_delete()`)

	cleaned, err := j.CleanupBatches(ctx)
	if err != nil {
		t.Fatalf("CleanupBatches: %v", err)
	}
	if cleaned["hs_batch"] != 25000 {
		t.Fatalf("Cleaned[hs_batch] = %d, want 25000", cleaned["hs_batch"])
	}
	if cleaned["hs_applied_batch"] != 12000 {
		t.Fatalf("Cleaned[hs_applied_batch] = %d, want 12000", cleaned["hs_applied_batch"])
	}

	if n := purgeCount(t, ctx, pool, `
		SELECT count(*) FROM hs_batch
		WHERE status = 'acked' AND acked_at IS NOT NULL AND acked_at < $1`, oldAcked); n != 0 {
		t.Fatalf("%d old acked hs_batch rows remain", n)
	}
	for _, peer := range []string{"sent-peer", "failed-peer", "ready-peer", "recent-peer", "null-ack-peer"} {
		if n := purgeCount(t, ctx, pool, `SELECT count(*) FROM hs_batch WHERE peer = $1`, peer); n != 1 {
			t.Errorf("hs_batch rows for %s = %d, want 1", peer, n)
		}
	}
	if n := purgeCount(t, ctx, pool, `
		SELECT count(*) FROM hs_applied_batch
		WHERE applied_at < $1`, base.AddDate(0, 0, -30)); n != 0 {
		t.Fatalf("%d old hs_applied_batch rows remain", n)
	}
	if n := purgeCount(t, ctx, pool, `SELECT count(*) FROM hs_applied_batch`); n != 1 {
		t.Fatalf("hs_applied_batch total remaining = %d, want 1 recent", n)
	}

	rows, err := pool.Query(ctx, `SELECT tbl, n FROM purge_delete_log ORDER BY id`)
	if err != nil {
		t.Fatalf("query purge_delete_log: %v", err)
	}
	defer rows.Close()
	type delChunk struct {
		tbl string
		n   int64
	}
	var chunks []delChunk
	for rows.Next() {
		var c delChunk
		if err := rows.Scan(&c.tbl, &c.n); err != nil {
			t.Fatalf("scan purge_delete_log: %v", err)
		}
		chunks = append(chunks, c)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows purge_delete_log: %v", err)
	}
	var batchChunks, appliedChunks []int64
	for _, c := range chunks {
		if c.n > 10000 {
			t.Errorf("DELETE on %s removed %d rows, want <= 10000", c.tbl, c.n)
		}
		if c.n == 0 {
			continue
		}
		switch c.tbl {
		case "hs_batch":
			batchChunks = append(batchChunks, c.n)
		case "hs_applied_batch":
			appliedChunks = append(appliedChunks, c.n)
		}
	}
	if len(batchChunks) != 3 {
		t.Errorf("hs_batch chunk counts = %v, want 3 chunks (10000,10000,5000)", batchChunks)
	}
	if len(appliedChunks) != 2 {
		t.Errorf("hs_applied_batch chunk counts = %v, want 2 chunks (10000,2000)", appliedChunks)
	}
}

func TestRunOnce_OrderAndErrorIsolation(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
	j := newJanitor(t, pool, fake, 3)

	// A missing future partition proves the ensure step ran first.
	future := base.AddDate(0, 0, 3)
	mustExec(t, pool, fmt.Sprintf("DROP TABLE %s",
		pgx.Identifier{partName("hs_txn", future)}.Sanitize()))

	// An offline peer proves MarkOfflineNodes ran and recorded its output.
	oldSeen := base.AddDate(0, 0, -8)
	purgeAddPeer(t, ctx, pool, "store-off", "store", "active", &oldSeen)

	oldAcked := base.AddDate(0, 0, -10)
	mustExec(t, pool, `
		INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no,
		                      txn_count, row_count, status, acked_at)
		VALUES (gen_random_uuid(), 'store1', 'trading', 1, 1, 1, 1, 'acked', $1)`, oldAcked)
	mustExec(t, pool, `
		INSERT INTO hs_applied_batch (peer, batch_id, applied_at)
		VALUES ('store1', gen_random_uuid(), $1)`, base.AddDate(0, 0, -40))

	// Removing hs_cursor makes PurgePartitions fail while MarkOfflineNodes and
	// CleanupBatches still succeed.
	mustExec(t, pool, `DROP TABLE hs_cursor`)

	res, err := j.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce returned error %v, want step errors recorded in Result.Failed", err)
	}
	if !contains(res.Created, dayKey(future)) {
		t.Errorf("Created = %v, want %s", res.Created, dayKey(future))
	}
	if !contains(res.OfflineNodes, "store-off") {
		t.Errorf("OfflineNodes = %v, want store-off", res.OfflineNodes)
	}
	if res.Failed["mark_offline"] != nil {
		t.Errorf("mark_offline failed unexpectedly: %v", res.Failed["mark_offline"])
	}
	if res.Failed["purge"] == nil {
		t.Errorf("Failed[purge] = nil, want the purge step error; Failed=%v", res.Failed)
	}
	if res.Cleaned["hs_batch"] != 1 || res.Cleaned["hs_applied_batch"] != 1 {
		t.Errorf("Cleaned = %v, want hs_batch=1 hs_applied_batch=1", res.Cleaned)
	}
	var remaining int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_batch WHERE status = 'acked'`).Scan(&remaining); err != nil {
		t.Fatalf("count remaining batches: %v", err)
	}
	if remaining != 0 {
		t.Errorf("%d acked hs_batch rows remain after cleanup", remaining)
	}
}

// A reader that locks hs_txn and then hs_outbox (the pull poll does) crosses the
// janitor, which holds hs_outbox exclusively once its first detach ran and then
// waits for hs_txn. PostgreSQL ends the cycle with 40P01; the janitor must treat
// that as contention and retry the day next pass, like a lock timeout, not fail
// the whole purge.
func TestPurge_DeadlockWithReaderRetainsDay(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
	j := newJanitor(t, pool, fake, 3)

	day := base.AddDate(0, 0, -2)
	purgeEnsureDay(t, ctx, pool, day)
	purgeSeedDay(t, ctx, pool, day, "trading", 10, 1)
	seen := base
	purgeAddPeer(t, ctx, pool, "store1", "store", "active", &seen)
	purgeSetCursor(t, ctx, pool, "store1", "trading", 10)

	reader := concConnect(t, ctx, testutil.DSN(t, pool))
	if _, err := reader.Exec(ctx, "BEGIN"); err != nil {
		t.Fatalf("begin reader: %v", err)
	}
	t.Cleanup(func() { _, _ = reader.Exec(context.Background(), "ROLLBACK") })
	if _, err := reader.Exec(ctx, `SELECT count(*) FROM hs_txn`); err != nil {
		t.Fatalf("reader hs_txn: %v", err)
	}

	type result struct {
		retained map[string]string
		err      error
	}
	done := make(chan result, 1)
	go func() {
		_, retained, err := j.PurgePartitions(ctx)
		done <- result{retained, err}
	}()
	// Let the janitor reach its second detach and block on the reader's hs_txn
	// lock before the reader asks for hs_outbox, so the janitor is the one whose
	// deadlock check fires first.
	time.Sleep(500 * time.Millisecond)
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		_, _ = reader.Exec(ctx, `SELECT count(*) FROM hs_outbox`)
	}()
	// The connection is not safe to share: wait for this use before the cleanup
	// rolls it back, whichever way the test ends.
	defer func() { <-readerDone }()

	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("PurgePartitions = %v, want the deadlocked day retained for the next pass", r.err)
		}
		if got := r.retained[dayKey(day)]; got != "lock_timeout" {
			t.Fatalf("Retained[%s] = %q, want lock_timeout", dayKey(day), got)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("PurgePartitions never returned")
	}
}
