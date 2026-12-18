//go:build integration

package admin_test

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/testutil"
)

func bfExec(t *testing.T, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func bfRegisterTable(t *testing.T, pool *pgxpool.Pool, table, channel, mode string, pkCols []string) {
	t.Helper()
	ctx := context.Background()
	if _, err := pool.Exec(ctx,
		`INSERT INTO hs_channel (channel) VALUES ($1) ON CONFLICT (channel) DO NOTHING`, channel); err != nil {
		t.Fatalf("insert channel %s: %v", channel, err)
	}
	if _, err := pool.Exec(ctx,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES ($1, $2, $3, $4)`,
		table, channel, mode, pkCols); err != nil {
		t.Fatalf("insert hs_table %s: %v", table, err)
	}
}

func bfCount(t *testing.T, pool *pgxpool.Pool, query string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return n
}

type bfOutboxRow struct {
	channel   string
	origin    string
	tableName string
	op        string
	pk        string
	rowData   string
}

func bfReadOutbox(t *testing.T, pool *pgxpool.Pool, table string) []bfOutboxRow {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
		SELECT channel, origin, table_name, op, pk::text, row_data::text
		  FROM hs_outbox
		 WHERE table_name = $1
		 ORDER BY pk, row_data`, table)
	if err != nil {
		t.Fatalf("read outbox %s: %v", table, err)
	}
	defer rows.Close()
	var out []bfOutboxRow
	for rows.Next() {
		var r bfOutboxRow
		if err := rows.Scan(&r.channel, &r.origin, &r.tableName, &r.op, &r.pk, &r.rowData); err != nil {
			t.Fatalf("scan outbox: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read outbox rows: %v", err)
	}
	return out
}

func TestBackfill_RowsEqualCaptureOutput(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()

	bfExec(t, pool, `CREATE TABLE public.bf_src (id int PRIMARY KEY, name text, amount numeric)`)
	bfExec(t, pool, `CREATE TABLE public.bf_ref (id int PRIMARY KEY, name text, amount numeric)`)
	bfExec(t, pool, `INSERT INTO public.bf_src (id, name, amount) VALUES (1, 'a', 10.50), (2, NULL, 0)`)

	bfRegisterTable(t, pool, "public.bf_src", "trading", "row", []string{"id"})
	bfRegisterTable(t, pool, "public.bf_ref", "trading", "row", []string{"id"})

	inst := admin.NewCaptureInstaller(pool)
	if err := inst.Install(ctx, "public.bf_src"); err != nil {
		t.Fatalf("install capture src: %v", err)
	}
	if err := inst.Install(ctx, "public.bf_ref"); err != nil {
		t.Fatalf("install capture ref: %v", err)
	}

	// Inserting into bf_ref after capture is installed produces the reference rows.
	bfExec(t, pool, `INSERT INTO public.bf_ref (id, name, amount) VALUES (1, 'a', 10.50), (2, NULL, 0)`)

	res, err := admin.Backfill(ctx, pool, admin.BackfillOptions{Table: "public.bf_src"})
	if err != nil {
		t.Fatalf("Backfill: %v", err)
	}
	if res.Rows != 2 || res.Chunks != 1 {
		t.Fatalf("Backfill result = %+v, want Rows=2 Chunks=1", res)
	}

	src := bfReadOutbox(t, pool, "public.bf_src")
	ref := bfReadOutbox(t, pool, "public.bf_ref")
	if len(src) != 2 || len(ref) != 2 {
		t.Fatalf("outbox rows src=%d ref=%d, want 2 each", len(src), len(ref))
	}
	normalize := func(rows []bfOutboxRow, from, to string) []bfOutboxRow {
		out := make([]bfOutboxRow, len(rows))
		for i, r := range rows {
			r.tableName = strings.ReplaceAll(r.tableName, from, to)
			out[i] = r
		}
		return out
	}
	got := normalize(src, "bf_src", "bf_ref")
	for i := range got {
		if got[i] != ref[i] {
			t.Errorf("row %d:\n backfill = %+v\n captured = %+v", i, got[i], ref[i])
		}
	}
	for _, r := range src {
		if r.tableName != "public.bf_src" {
			t.Errorf("backfill table_name = %q, want public.bf_src", r.tableName)
		}
		if r.origin != "store-017" {
			t.Errorf("backfill origin = %q, want store-017", r.origin)
		}
		if r.op != "I" {
			t.Errorf("backfill op = %q, want I", r.op)
		}
		if r.channel != "trading" {
			t.Errorf("backfill channel = %q, want trading", r.channel)
		}
	}
}

// TestBackfill_D037_FidelityEqualsCapture: backfill writes the same outbox row
// as capture for values to_jsonb alone would change (jsonb null literal, float
// -0, XML declaration), so a backfilled row arrives unchanged (D-037.3).
func TestBackfill_D037_FidelityEqualsCapture(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()
	ddl := `(id int PRIMARY KEY, j jsonb, f float8, x xml)`
	bfExec(t, pool, `CREATE TABLE public.bf_fx_src `+ddl)
	bfExec(t, pool, `CREATE TABLE public.bf_fx_ref `+ddl)
	vals := `(1, 'null'::jsonb, '-0'::float8, '<?xml version="1.0"?><a>1</a>'::xml)`
	bfExec(t, pool, `INSERT INTO public.bf_fx_src VALUES `+vals)
	bfRegisterTable(t, pool, "public.bf_fx_src", "trading", "row", []string{"id"})
	bfRegisterTable(t, pool, "public.bf_fx_ref", "trading", "row", []string{"id"})
	inst := admin.NewCaptureInstaller(pool)
	for _, tb := range []string{"public.bf_fx_src", "public.bf_fx_ref"} {
		if err := inst.Install(ctx, tb); err != nil {
			t.Fatalf("install capture %s: %v", tb, err)
		}
	}
	bfExec(t, pool, `INSERT INTO public.bf_fx_ref VALUES `+vals)
	if _, err := admin.Backfill(ctx, pool, admin.BackfillOptions{Table: "public.bf_fx_src"}); err != nil {
		t.Fatalf("Backfill: %v", err)
	}
	src := bfReadOutbox(t, pool, "public.bf_fx_src")
	ref := bfReadOutbox(t, pool, "public.bf_fx_ref")
	if len(src) != 1 || len(ref) != 1 {
		t.Fatalf("outbox rows src=%d ref=%d, want 1 each", len(src), len(ref))
	}
	if src[0].rowData != ref[0].rowData {
		t.Fatalf("backfill row_data differs from capture:\nbackfill %s\ncapture  %s", src[0].rowData, ref[0].rowData)
	}
}

// TestBackfill_ByteCountMatchesOutbox: each backfill chunk registers the byte
// total of the outbox rows it inserted, so max_bytes bounds backfilled batches.
func TestBackfill_ByteCountMatchesOutbox(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()
	bfExec(t, pool, `CREATE TABLE public.bf_bytes (id int PRIMARY KEY, v text)`)
	bfExec(t, pool, `INSERT INTO public.bf_bytes VALUES (1, 'a'), (2, 'bb'), (3, repeat('x', 100))`)
	bfRegisterTable(t, pool, "public.bf_bytes", "trading", "row", []string{"id"})
	if _, err := admin.Backfill(ctx, pool, admin.BackfillOptions{Table: "public.bf_bytes"}); err != nil {
		t.Fatalf("Backfill: %v", err)
	}
	var rows, bytes, outboxBytes int64
	if err := pool.QueryRow(ctx, `SELECT t.row_count, t.byte_count,
		(SELECT coalesce(sum(pg_column_size(o.row_data)), 0)
		   FROM hs_outbox o
		  WHERE o.day = t.day AND o.txid = t.txid AND o.channel = t.channel)
		  FROM hs_txn t
		 WHERE t.channel = 'trading' AND t.commit_no IS NOT NULL`).Scan(&rows, &bytes, &outboxBytes); err != nil {
		t.Fatalf("read hs_txn: %v", err)
	}
	if rows != 3 {
		t.Fatalf("row_count = %d, want 3", rows)
	}
	if bytes <= 0 || bytes != outboxBytes {
		t.Fatalf("byte_count = %d, outbox bytes = %d", bytes, outboxBytes)
	}
}

func TestBackfill_ChunksAndCommitNumbers(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()

	bfExec(t, pool, `
		CREATE TABLE public.bf_chunks (
		  store_id int NOT NULL,
		  line_no int NOT NULL,
		  val text,
		  PRIMARY KEY (store_id, line_no)
		)`)
	bfExec(t, pool, `
		INSERT INTO public.bf_chunks (store_id, line_no, val)
		SELECT i % 12, i, 'v' || i FROM generate_series(0, 11999) AS i`)
	bfRegisterTable(t, pool, "public.bf_chunks", "trading", "row", []string{"store_id", "line_no"})

	res, err := admin.Backfill(ctx, pool, admin.BackfillOptions{
		Table:     "public.bf_chunks",
		ChunkRows: 5000,
	})
	if err != nil {
		t.Fatalf("Backfill: %v", err)
	}
	if res.Rows != 12000 || res.Chunks != 3 {
		t.Fatalf("Backfill result = %+v, want Rows=12000 Chunks=3", res)
	}

	rows, err := pool.Query(ctx, `
		SELECT commit_no, row_count
		  FROM hs_txn
		 WHERE channel = 'trading'
		 ORDER BY commit_no`)
	if err != nil {
		t.Fatalf("query hs_txn: %v", err)
	}
	defer rows.Close()
	var commitNos []int64
	var rowCounts []int
	seen := map[int64]bool{}
	for rows.Next() {
		var commitNo *int64
		var rowCount int
		if err := rows.Scan(&commitNo, &rowCount); err != nil {
			t.Fatalf("scan hs_txn: %v", err)
		}
		if commitNo == nil {
			t.Fatal("hs_txn commit_no is NULL")
		}
		if seen[*commitNo] {
			t.Fatalf("duplicate commit_no %d", *commitNo)
		}
		seen[*commitNo] = true
		commitNos = append(commitNos, *commitNo)
		rowCounts = append(rowCounts, rowCount)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read hs_txn rows: %v", err)
	}
	if len(rowCounts) != 3 {
		t.Fatalf("hs_txn rows = %d, want 3", len(rowCounts))
	}
	for i := 1; i < len(commitNos); i++ {
		if commitNos[i] <= commitNos[i-1] {
			t.Fatalf("commit numbers not increasing: %v", commitNos)
		}
	}
	wantCounts := []int{5000, 5000, 2000}
	for i := range wantCounts {
		if rowCounts[i] != wantCounts[i] {
			t.Errorf("chunk %d row_count = %d, want %d", i+1, rowCounts[i], wantCounts[i])
		}
	}

	orows, err := pool.Query(ctx, `
		SELECT t.commit_no, t.row_count, o.channel, o.origin, o.op,
		       (o.pk->>'store_id')::int, (o.pk->>'line_no')::int
		  FROM hs_outbox o
		  JOIN hs_txn t ON t.day = o.day AND t.txid = o.txid AND t.channel = o.channel
		 WHERE o.table_name = 'public.bf_chunks'
		 ORDER BY t.commit_no, o.seq`)
	if err != nil {
		t.Fatalf("query outbox order: %v", err)
	}
	defer orows.Close()

	type pk struct{ store, line int }
	var got []pk
	perCommit := map[int64]int{}
	for orows.Next() {
		var commitNo int64
		var rowCount int
		var channel, origin, op string
		var p pk
		if err := orows.Scan(&commitNo, &rowCount, &channel, &origin, &op, &p.store, &p.line); err != nil {
			t.Fatalf("scan ordered outbox: %v", err)
		}
		if channel != "trading" || origin != "store-017" || op != "I" {
			t.Fatalf("row metadata channel=%s origin=%s op=%s", channel, origin, op)
		}
		perCommit[commitNo]++
		got = append(got, p)
	}
	if err := orows.Err(); err != nil {
		t.Fatalf("read ordered outbox rows: %v", err)
	}
	if len(got) != 12000 {
		t.Fatalf("outbox rows = %d, want 12000", len(got))
	}
	want := make([]pk, 0, 12000)
	for i := 0; i < 12000; i++ {
		want = append(want, pk{store: i % 12, line: i})
	}
	sort.Slice(want, func(i, j int) bool {
		if want[i].store != want[j].store {
			return want[i].store < want[j].store
		}
		return want[i].line < want[j].line
	})
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("pk at position %d = %+v, want %+v (rows not primary-key ordered)", i, got[i], want[i])
		}
	}
	for i, cno := range commitNos {
		if perCommit[cno] != wantCounts[i] {
			t.Errorf("commit %d has %d outbox rows, want %d", cno, perCommit[cno], wantCounts[i])
		}
	}
}

func TestBackfill_FailsBeyondMaxTxnRows(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()

	bfExec(t, pool, `CREATE TABLE public.bf_max (id int PRIMARY KEY, name text)`)
	bfExec(t, pool, `INSERT INTO public.bf_max (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')`)
	bfRegisterTable(t, pool, "public.bf_max", "trading", "row", []string{"id"})

	var dbName string
	if err := pool.QueryRow(ctx, `SELECT current_database()`).Scan(&dbName); err != nil {
		t.Fatalf("current_database: %v", err)
	}
	bfExec(t, pool, fmt.Sprintf(`ALTER DATABASE %s SET hubsync.max_txn_rows = '2'`,
		pgx.Identifier{dbName}.Sanitize()))
	fresh := openFreshPool(t, pool)

	res, err := admin.Backfill(ctx, fresh, admin.BackfillOptions{
		Table:     "public.bf_max",
		ChunkRows: 5,
	})
	if err == nil {
		t.Fatalf("Backfill with ChunkRows=5 over max_txn_rows=2 returned %+v, want error", res)
	}
	if !strings.Contains(err.Error(), "max_txn_rows") {
		t.Errorf("error = %q, want it to mention max_txn_rows", err.Error())
	}
	if res.Rows != 0 || res.Chunks != 0 {
		t.Errorf("result after rejected chunk = %+v, want zero", res)
	}
	if n := bfCount(t, fresh, `SELECT count(*) FROM hs_outbox`); n != 0 {
		t.Errorf("hs_outbox rows after rejected chunk = %d, want 0", n)
	}

	// A chunk at the limit is accepted and commits three rows in two chunks.
	res, err = admin.Backfill(ctx, fresh, admin.BackfillOptions{
		Table:     "public.bf_max",
		ChunkRows: 2,
	})
	if err != nil {
		t.Fatalf("Backfill with ChunkRows=2: %v", err)
	}
	if res.Rows != 3 || res.Chunks != 2 {
		t.Fatalf("Backfill result = %+v, want Rows=3 Chunks=2", res)
	}
	if n := bfCount(t, fresh, `SELECT count(*) FROM hs_outbox WHERE table_name = 'public.bf_max'`); n != 3 {
		t.Errorf("hs_outbox rows = %d, want 3", n)
	}
}

func TestBackfill_CancelLeavesCompletedChunks(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()

	bfExec(t, pool, `CREATE TABLE public.bf_cancel (id int PRIMARY KEY, name text)`)
	bfExec(t, pool, `INSERT INTO public.bf_cancel (id, name) VALUES (1, 'one'), (2, 'two'), (3, 'three')`)
	bfRegisterTable(t, pool, "public.bf_cancel", "trading", "row", []string{"id"})

	// Block only the insertion of the second row so the first chunk commits and
	// the second chunk is deterministically in flight when the test cancels.
	bfExec(t, pool, `
		CREATE FUNCTION public.bf_block_second() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
		  IF NEW.table_name = 'public.bf_cancel'
		     AND NEW.op = 'I'
		     AND (NEW.row_data->>'id')::int = 2 THEN
		    PERFORM pg_advisory_xact_lock(4242424242);
		  END IF;
		  RETURN NEW;
		END $$`)
	bfExec(t, pool, `
		CREATE TRIGGER bf_block_second BEFORE INSERT ON public.hs_outbox
		  FOR EACH ROW EXECUTE FUNCTION public.bf_block_second()`)

	lockConn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire lock connection: %v", err)
	}
	defer lockConn.Release()
	if _, err := lockConn.Exec(ctx, `SELECT pg_advisory_lock(4242424242)`); err != nil {
		t.Fatalf("take advisory lock: %v", err)
	}

	bctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type backfillOutcome struct {
		res admin.BackfillResult
		err error
	}
	done := make(chan backfillOutcome, 1)
	go func() {
		res, err := admin.Backfill(bctx, pool, admin.BackfillOptions{
			Table:     "public.bf_cancel",
			ChunkRows: 1,
		})
		done <- backfillOutcome{res: res, err: err}
	}()

	deadline := time.Now().Add(15 * time.Second)
	for {
		var waiting int
		if err := pool.QueryRow(ctx, `
			SELECT count(*)
			  FROM pg_stat_activity
			 WHERE datname = current_database()
			   AND state = 'active'
			   AND wait_event_type = 'Lock'
			   AND wait_event = 'advisory'`).Scan(&waiting); err != nil {
			t.Fatalf("check waiting backend: %v", err)
		}
		if waiting > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("backfill never blocked on second chunk")
		}
		time.Sleep(20 * time.Millisecond)
	}

	cancel()
	var outcome backfillOutcome
	select {
	case outcome = <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("Backfill did not return after cancel")
	}
	if outcome.err == nil {
		t.Fatal("Backfill after cancel returned nil error")
	}
	if !errors.Is(outcome.err, context.Canceled) && !strings.Contains(outcome.err.Error(), "context canceled") {
		t.Errorf("Backfill cancel error = %v, want context.Canceled", outcome.err)
	}
	if outcome.res.Rows != 1 || outcome.res.Chunks != 1 {
		t.Errorf("partial result = %+v, want Rows=1 Chunks=1", outcome.res)
	}
	if n := bfCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'public.bf_cancel'`); n != 1 {
		t.Errorf("outbox rows after cancel = %d, want 1 committed chunk", n)
	}
	if n := bfCount(t, pool, `SELECT count(*) FROM hs_txn WHERE channel = 'trading' AND commit_no IS NOT NULL`); n != 1 {
		t.Errorf("committed hs_txn rows after cancel = %d, want 1", n)
	}

	if _, err := lockConn.Exec(ctx, `SELECT pg_advisory_unlock(4242424242)`); err != nil {
		t.Fatalf("release advisory lock: %v", err)
	}

	res, err := admin.Backfill(ctx, pool, admin.BackfillOptions{
		Table:     "public.bf_cancel",
		ChunkRows: 1,
	})
	if err != nil {
		t.Fatalf("re-run after cancel: %v", err)
	}
	if res.Rows != 3 || res.Chunks != 3 {
		t.Fatalf("re-run result = %+v, want Rows=3 Chunks=3", res)
	}
	if n := bfCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'public.bf_cancel'`); n != 4 {
		t.Errorf("outbox rows after re-run = %d, want 4 (1 committed + 3 re-emitted)", n)
	}
}

func TestBackfill_UnknownTable(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()

	bfExec(t, pool, `CREATE TABLE public.bf_unregistered (id int PRIMARY KEY)`)

	res, err := admin.Backfill(ctx, pool, admin.BackfillOptions{Table: "public.bf_unregistered"})
	if err == nil {
		t.Fatalf("Backfill unregistered table returned %+v, want error", res)
	}
	if !strings.Contains(err.Error(), "hs_table") {
		t.Errorf("error = %q, want it to mention hs_table", err.Error())
	}
	if n := bfCount(t, pool, `SELECT count(*) FROM hs_outbox`); n != 0 {
		t.Errorf("hs_outbox rows = %d, want 0", n)
	}
}

// TestBackfill_D028_CanonicalTableNameForQuotedNames: backfill writes the same
// canonical unquoted <schema>.<relname> into hs_outbox as capture does, for
// names that need quoting as SQL (reserved words, mixed case, spaces, unicode).
func TestBackfill_D028_CanonicalTableNameForQuotedNames(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-018")
	ctx := context.Background()
	bfExec(t, pool, `CREATE SCHEMA "select"`)
	for _, name := range []string{"public.order", "select.Mixed Case", "public.T\u00e4ble \u65e5\u672c"} {
		schema, rel, _ := strings.Cut(name, ".")
		ident := pgx.Identifier{schema, rel}.Sanitize()
		bfExec(t, pool, `CREATE TABLE `+ident+` ("user" int PRIMARY KEY, v text)`)
		bfExec(t, pool, `INSERT INTO `+ident+` VALUES (1, 'a'), (2, 'b')`)
		bfRegisterTable(t, pool, name, "trading", "row", []string{"user"})
		if _, err := admin.Backfill(ctx, pool, admin.BackfillOptions{Table: name}); err != nil {
			t.Fatalf("Backfill %q: %v", name, err)
		}
		if got := bfCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = $1`, name); got != 2 {
			var names []string
			rows, _ := pool.Query(ctx, `SELECT DISTINCT table_name FROM hs_outbox`)
			for rows.Next() {
				var n string
				_ = rows.Scan(&n)
				names = append(names, n)
			}
			rows.Close()
			t.Errorf("hs_outbox rows named %q = %d, want 2 (outbox names: %q)", name, got, names)
		}
	}
}

// TestBackfill_LocksChunkRowsAgainstConcurrentWriter races an application
// update against a backfill chunk while the chunk is uncommitted. The chunk
// row locks must make the writer wait until the backfill commits; otherwise
// the writer gets a lower commit_no and the stale backfill image is applied
// last by the receiver.
func TestBackfill_LocksChunkRowsAgainstConcurrentWriter(t *testing.T) {
	const iterations = 8
	const pauseLock = int64(4242424243)
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()

	bfExec(t, pool, `
		CREATE FUNCTION public.bf_race_pause() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
		  IF NEW.table_name LIKE 'public.bf_race_%' AND NEW.op = 'I' THEN
		    PERFORM pg_advisory_xact_lock(`+fmt.Sprint(pauseLock)+`);
		  END IF;
		  RETURN NEW;
		END $$`)
	bfExec(t, pool, `
		CREATE TRIGGER bf_race_pause BEFORE INSERT ON public.hs_outbox
		  FOR EACH ROW EXECUTE FUNCTION public.bf_race_pause()`)

	lockConn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire lock connection: %v", err)
	}
	defer lockConn.Release()

	inst := admin.NewCaptureInstaller(pool)
	for iter := 0; iter < iterations; iter++ {
		t.Run(fmt.Sprintf("iteration %d", iter), func(t *testing.T) {
			short := fmt.Sprintf("bf_race_%d", iter)
			table := "public." + short
			bfExec(t, pool, `CREATE TABLE `+table+` (id int PRIMARY KEY, v text)`)
			bfExec(t, pool, `INSERT INTO `+table+` (id, v) VALUES (1, 'old')`)
			bfRegisterTable(t, pool, table, "trading", "row", []string{"id"})
			if err := inst.Install(ctx, table); err != nil {
				t.Fatalf("install capture: %v", err)
			}

			if _, err := lockConn.Exec(ctx, `SELECT pg_advisory_lock($1)`, pauseLock); err != nil {
				t.Fatalf("take advisory lock: %v", err)
			}
			defer func() {
				_, _ = lockConn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, pauseLock)
			}()

			type backfillOutcome struct {
				res admin.BackfillResult
				err error
			}
			backfillDone := make(chan backfillOutcome, 1)
			go func() {
				res, err := admin.Backfill(ctx, pool, admin.BackfillOptions{Table: table})
				backfillDone <- backfillOutcome{res: res, err: err}
			}()

			deadline := time.Now().Add(15 * time.Second)
			for {
				var waiting int
				if err := pool.QueryRow(ctx, `
					SELECT count(*)
					  FROM pg_stat_activity
					 WHERE datname = current_database()
					   AND state = 'active'
					   AND wait_event_type = 'Lock'
					   AND wait_event = 'advisory'`).Scan(&waiting); err != nil {
					t.Fatalf("check waiting backfill backend: %v", err)
				}
				if waiting > 0 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("backfill never reached the hs_outbox pause trigger")
				}
				time.Sleep(10 * time.Millisecond)
			}

			writerConn, err := pool.Acquire(ctx)
			if err != nil {
				t.Fatalf("acquire writer connection: %v", err)
			}
			defer writerConn.Release()
			var writerPID int32
			if err := writerConn.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&writerPID); err != nil {
				t.Fatalf("writer pid: %v", err)
			}
			writerDone := make(chan error, 1)
			go func() {
				_, err := writerConn.Exec(ctx, `UPDATE `+table+` SET v = 'new' WHERE id = 1`)
				writerDone <- err
			}()

			early := false
			writerDeadline := time.Now().Add(15 * time.Second)
			for {
				select {
				case err := <-writerDone:
					if err != nil {
						t.Fatalf("writer update: %v", err)
					}
					early = true
				default:
				}
				if early {
					break
				}
				var waitType *string
				if err := pool.QueryRow(ctx, `
					SELECT wait_event_type FROM pg_stat_activity WHERE pid = $1`,
					writerPID).Scan(&waitType); err != nil {
					t.Fatalf("query writer wait: %v", err)
				}
				if waitType != nil && *waitType == "Lock" {
					break
				}
				if time.Now().After(writerDeadline) {
					t.Fatal("writer did not complete or block")
				}
				time.Sleep(5 * time.Millisecond)
			}

			if _, err := lockConn.Exec(ctx, `SELECT pg_advisory_unlock($1)`, pauseLock); err != nil {
				t.Fatalf("release advisory lock: %v", err)
			}

			var bf backfillOutcome
			select {
			case bf = <-backfillDone:
			case <-time.After(15 * time.Second):
				t.Fatal("backfill did not finish after pause release")
			}
			if bf.err != nil {
				t.Fatalf("Backfill: %v", bf.err)
			}
			if bf.res.Rows != 1 || bf.res.Chunks != 1 {
				t.Fatalf("Backfill result = %+v, want Rows=1 Chunks=1", bf.res)
			}
			if !early {
				select {
				case err := <-writerDone:
					if err != nil {
						t.Fatalf("writer update: %v", err)
					}
				case <-time.After(15 * time.Second):
					t.Fatal("writer did not finish after backfill commit")
				}
			}

			rows, err := pool.Query(ctx, `
				SELECT t.commit_no, o.op::text, o.row_data->>'v'
				  FROM hs_outbox o
				  JOIN hs_txn t
				    ON t.day = o.day AND t.txid = o.txid AND t.channel = o.channel
				 WHERE o.table_name = $1 AND o.pk = '{"id": 1}'::jsonb
				 ORDER BY t.commit_no, o.seq`, table)
			if err != nil {
				t.Fatalf("read ordered outbox rows: %v", err)
			}
			defer rows.Close()
			type orderedRow struct {
				commitNo int64
				op       string
				v        string
			}
			var got []orderedRow
			for rows.Next() {
				var r orderedRow
				if err := rows.Scan(&r.commitNo, &r.op, &r.v); err != nil {
					t.Fatalf("scan ordered outbox row: %v", err)
				}
				got = append(got, r)
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("rows: %v", err)
			}
			if early {
				t.Errorf("writer committed before the uncommitted backfill chunk finished (row lock not held)")
			}
			if len(got) != 2 {
				t.Fatalf("ordered outbox rows = %+v, want 2 (backfill I then writer U)", got)
			}
			if got[0].op != "I" || got[0].v != "old" || got[1].op != "U" || got[1].v != "new" {
				t.Errorf("ordered outbox rows = %+v, want I/old then U/new (stale image must not have a higher commit_no)", got)
			}
		})
	}
}

func TestBackfill_FutureTimestampGuard(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()
	fixed := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: fixed}

	bfExec(t, pool, `CREATE TABLE public.bf_future (
		id int PRIMARY KEY, name text NOT NULL,
		updated_at timestamptz NOT NULL, updated_by text NOT NULL, deleted_at timestamptz)`)
	bfRegisterTable(t, pool, "public.bf_future", "shared", "row", []string{"id"})
	bfExec(t, pool, `INSERT INTO public.bf_future (id, name, updated_at, updated_by)
		VALUES (1, 'far', '2026-06-01T13:00:00Z', 'store-017')`)

	_, err := admin.Backfill(ctx, pool, admin.BackfillOptions{
		Table: "public.bf_future", Clock: clk, MaxFutureSkew: 5 * time.Minute,
	})
	if !errors.Is(err, admin.ErrBackfillFutureTimestamp) {
		t.Fatalf("Backfill future timestamp err = %v, want ErrBackfillFutureTimestamp", err)
	}
	if !strings.Contains(err.Error(), "--allow-future-timestamps") {
		t.Fatalf("Backfill future error = %q, want mention of --allow-future-timestamps", err)
	}
	if rows := bfReadOutbox(t, pool, "public.bf_future"); len(rows) != 0 {
		t.Fatalf("outbox rows after refused backfill = %d, want 0", len(rows))
	}

	// The flag allows emitting the same rows.
	res, err := admin.Backfill(ctx, pool, admin.BackfillOptions{
		Table: "public.bf_future", Clock: clk, MaxFutureSkew: 5 * time.Minute,
		AllowFutureTimestamps: true,
	})
	if err != nil {
		t.Fatalf("Backfill with AllowFutureTimestamps: %v", err)
	}
	if res.Rows != 1 {
		t.Fatalf("Backfill rows = %d, want 1", res.Rows)
	}

	// Rows within the skew pass without the flag.
	bfExec(t, pool, `DELETE FROM hs_outbox WHERE table_name = 'public.bf_future'`)
	bfExec(t, pool, `UPDATE public.bf_future SET updated_at = '2026-06-01T12:05:00Z' WHERE id = 1`)
	res, err = admin.Backfill(ctx, pool, admin.BackfillOptions{
		Table: "public.bf_future", Clock: clk, MaxFutureSkew: 5 * time.Minute,
	})
	if err != nil || res.Rows != 1 {
		t.Fatalf("Backfill within skew = (%+v, %v), want 1 row", res, err)
	}
}

func TestBackfill_NonTimestampUpdatedAtNotGuarded(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()
	fixed := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: fixed}

	cases := []struct {
		name      string
		table     string
		colType   string
		insertSQL string
		wantAt    []string
	}{
		{
			name:    "text",
			table:   "public.bf_text_updated",
			colType: "text",
			insertSQL: `INSERT INTO public.bf_text_updated (id, name, updated_at)
				VALUES (1, 'a', 'not-a-date'), (2, 'b', '9999-12-31T23:59:59Z')`,
			wantAt: []string{"not-a-date", "9999-12-31T23:59:59Z"},
		},
		{
			name:    "integer",
			table:   "public.bf_int_updated",
			colType: "integer",
			insertSQL: `INSERT INTO public.bf_int_updated (id, name, updated_at)
				VALUES (1, 'a', -1), (2, 'b', 999999999)`,
			wantAt: []string{"-1", "999999999"},
		},
		{
			name:    "date",
			table:   "public.bf_date_updated",
			colType: "date",
			insertSQL: `INSERT INTO public.bf_date_updated (id, name, updated_at)
				VALUES (1, 'a', '2026-06-01'), (2, 'b', '9999-12-31')`,
			wantAt: []string{"2026-06-01", "9999-12-31"},
		},
		{
			name:    "timestamp without time zone",
			table:   "public.bf_ts_updated",
			colType: "timestamp without time zone",
			insertSQL: `INSERT INTO public.bf_ts_updated (id, name, updated_at)
				VALUES (1, 'a', '2026-06-01 12:00:00'), (2, 'b', '9999-12-31 23:59:59')`,
			wantAt: []string{"2026-06-01T12:00:00", "9999-12-31T23:59:59"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bfExec(t, pool, fmt.Sprintf(`CREATE TABLE %s (
				id int PRIMARY KEY, name text NOT NULL, updated_at %s NOT NULL)`, tc.table, tc.colType))
			bfRegisterTable(t, pool, tc.table, "trading", "row", []string{"id"})
			bfExec(t, pool, tc.insertSQL)

			res, err := admin.Backfill(ctx, pool, admin.BackfillOptions{
				Table: tc.table, Clock: clk, MaxFutureSkew: 5 * time.Minute,
			})
			if err != nil {
				t.Fatalf("Backfill %s updated_at: %v", tc.colType, err)
			}
			if res.Rows != 2 || res.Chunks != 1 {
				t.Fatalf("Backfill result = %+v, want Rows=2 Chunks=1", res)
			}
			rows := bfReadOutbox(t, pool, tc.table)
			if len(rows) != 2 {
				t.Fatalf("outbox rows = %d, want 2", len(rows))
			}
			for i, want := range tc.wantAt {
				var got string
				if err := pool.QueryRow(ctx, `
					SELECT row_data->>'updated_at'
					  FROM hs_outbox
					 WHERE table_name = $1 AND (pk->>'id')::int = $2`,
					tc.table, i+1).Scan(&got); err != nil {
					t.Fatalf("read outbox updated_at row %d: %v", i+1, err)
				}
				if got != want {
					t.Errorf("row %d updated_at = %q, want %q", i+1, got, want)
				}
			}
		})
	}
}
