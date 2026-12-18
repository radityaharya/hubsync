//go:build integration && bench

package bench_test

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/capture"
	"hubsync/internal/db"
	bench "hubsync/test/bench"
)

const (
	f001DefaultRows      = 1000
	f001FullRows         = 100_000
	f001RowThreshold     = 3.0 // spec section 12 (F-001): at most 3x the bare insert, single connection
	f001StatementRows    = 30000
	f001StatementMax     = 3.0 // spec section 12 (F-003): at most 3x bare statement time
	f001CeilingTarget    = 500.0
	f001ParallelClients  = 8
	f001StatementBareTbl = "bench_f001_stmt_bare"
	f001StatementCapTbl  = "bench_f001_stmt_cap"
	f001RowBareTbl       = "bench_f001_bare"
	f001RowCapTbl        = "bench_f001_cap"
	f001CeilingTbl       = "bench_f001_ceiling"
)

// TestM4Bench_F001RowCapture re-measures F-001: row-mode capture on a
// 10-column single-row INSERT per transaction against the bare table, N rows
// on one connection and on 8 parallel connections, 3 repetitions each in the
// full run. Spec threshold (F-001): at most 3x the bare insert on one connection; the
// 8-connection ratio is reported for information.
func TestM4Bench_F001RowCapture(t *testing.T) {
	ctx := context.Background()
	rows := f001DefaultRows
	if fullRun() {
		rows = f001FullRows
	}
	rows = envInt(t, "HS_BENCH_F001_ROWS", rows)
	reps := 1
	if fullRun() {
		reps = 3
	}
	reps = envInt(t, "HS_BENCH_REPS", reps)
	if rows <= 0 || reps <= 0 {
		t.Fatalf("rows=%d reps=%d must be positive", rows, reps)
	}
	t.Logf("machine: %s", bench.MachineInfo())

	pool := newNamedMigratedPool(t, benchNodeID, f001ParallelClients+2)
	pgSettings, err := postgresSettings(ctx, pool)
	if err != nil {
		t.Fatalf("read postgres settings: %v", err)
	}
	t.Logf("pg settings: %s", pgSettings)
	createCaptureTable(t, pool, f001RowBareTbl, false)
	createCaptureTable(t, pool, f001RowCapTbl, true)

	bareSQL := singleInsertSQL(f001RowBareTbl)
	capSQL := singleInsertSQL(f001RowCapTbl)
	args := singleRowArgs()
	truncateAll := func() {
		t.Helper()
		if err := truncateTables(ctx, pool,
			"public."+f001RowBareTbl, "public."+f001RowCapTbl,
			"public.hs_outbox", "public.hs_txn"); err != nil {
			t.Fatalf("truncate row capture tables: %v", err)
		}
	}

	// One-connection workload: a single acquired pgx connection executes all
	// inserts sequentially.
	singleConn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire single connection: %v", err)
	}
	singleReleased := false
	releaseSingle := func() {
		if !singleReleased {
			singleConn.Release()
			singleReleased = true
		}
	}
	defer releaseSingle()
	warm := rows
	if warm > 200 {
		warm = 200
	}
	if err := runInserts(ctx, singleConn.Conn(), bareSQL, args, warm); err != nil {
		t.Fatalf("warmup bare: %v", err)
	}
	if err := runInserts(ctx, singleConn.Conn(), capSQL, args, warm); err != nil {
		t.Fatalf("warmup captured: %v", err)
	}

	singleBare := make([]time.Duration, reps)
	singleCap := make([]time.Duration, reps)
	for rep := 1; rep <= reps; rep++ {
		truncateAll()
		start := time.Now()
		if err := runInserts(ctx, singleConn.Conn(), bareSQL, args, rows); err != nil {
			t.Fatalf("single bare rep %d: %v", rep, err)
		}
		bareDur := time.Since(start)
		truncateAll()
		start = time.Now()
		if err := runInserts(ctx, singleConn.Conn(), capSQL, args, rows); err != nil {
			t.Fatalf("single captured rep %d: %v", rep, err)
		}
		capDur := time.Since(start)
		singleBare[rep-1] = bareDur
		singleCap[rep-1] = capDur
		ratio := float64(capDur) / float64(bareDur)
		t.Logf("F001_ROW conn=1 rep=%d rows=%d bare_ms=%.1f captured_ms=%.1f ratio=%.3f overhead_pct=%.1f",
			rep, rows, float64(bareDur.Microseconds())/1000, float64(capDur.Microseconds())/1000,
			ratio, (ratio-1)*100)
	}
	releaseSingle()

	// Eight parallel connections, each running its share of the same total N
	// rows concurrently.
	parallelBare := make([]time.Duration, reps)
	parallelCap := make([]time.Duration, reps)
	conns := make([]*pgxpool.Conn, 0, f001ParallelClients)
	for i := 0; i < f001ParallelClients; i++ {
		c, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatalf("acquire parallel connection %d: %v", i+1, err)
		}
		defer c.Release()
		conns = append(conns, c)
	}
	perWorker := make([]int, f001ParallelClients)
	for i := range perWorker {
		perWorker[i] = rows / f001ParallelClients
	}
	for i := 0; i < rows%f001ParallelClients; i++ {
		perWorker[i]++
	}
	for rep := 1; rep <= reps; rep++ {
		truncateAll()
		start := time.Now()
		if err := runInsertsParallel(ctx, conns, bareSQL, args, perWorker); err != nil {
			t.Fatalf("parallel bare rep %d: %v", rep, err)
		}
		bareDur := time.Since(start)
		truncateAll()
		start = time.Now()
		if err := runInsertsParallel(ctx, conns, capSQL, args, perWorker); err != nil {
			t.Fatalf("parallel captured rep %d: %v", rep, err)
		}
		capDur := time.Since(start)
		parallelBare[rep-1] = bareDur
		parallelCap[rep-1] = capDur
		ratio := float64(capDur) / float64(bareDur)
		t.Logf("F001_ROW conn=%d rep=%d rows=%d bare_ms=%.1f captured_ms=%.1f ratio=%.3f overhead_pct=%.1f",
			f001ParallelClients, rep, rows, float64(bareDur.Microseconds())/1000,
			float64(capDur.Microseconds())/1000, ratio, (ratio-1)*100)
	}

	singleRatios := ratiosOf(singleCap, singleBare)
	parallelRatios := ratiosOf(parallelCap, parallelBare)
	singleMedian := medianOf(singleRatios)
	parallelMedian := medianOf(parallelRatios)
	verdict := bench.VerdictPass
	if singleMedian > f001RowThreshold {
		verdict = bench.VerdictMiss
	}
	t.Logf("F001_ROW_SUMMARY rows=%d reps=%d conn1_median_ratio=%.3f conn1_overhead_pct=%.1f conn%d_median_ratio=%.3f conn%d_overhead_pct=%.1f threshold_ratio=%.2f verdict=%s",
		rows, reps, singleMedian, (singleMedian-1)*100,
		f001ParallelClients, parallelMedian, f001ParallelClients, (parallelMedian-1)*100,
		f001RowThreshold, verdict)

	perfMetric(t, "f001_row_ratio_1conn", singleMedian, "x", lowerIsBetter, false)
	perfMetric(t, "f001_row_ratio_8conn", parallelMedian, "x", lowerIsBetter, false)

	measured := fmt.Sprintf("1 conn ratio %.3fx (+%.1f%%) over %d reps; %d parallel conns ratio %.3fx (+%.1f%%); rows=%d; bare/captured per rep [%s | %s]",
		singleMedian, (singleMedian-1)*100, reps, f001ParallelClients, parallelMedian, (parallelMedian-1)*100, rows,
		formatRatios(singleRatios), formatRatios(parallelRatios))
	recordBenchResult(t, bench.Result{
		Threshold: "Row-mode capture: 10-column single-row insert at most 3x the bare insert (F-001; 8-conn ratio informational)",
		Measured:  measured,
		Verdict:   verdict,
		Size:      fmt.Sprintf("N=%d rows per config, %d repetitive runs, 1 conn and %d parallel conns", rows, reps, f001ParallelClients),
		Settings:  benchSettingsLine(pgSettings),
		Date:      todayUTC(),
	})
}

// TestM4Bench_F001Statement30k measures a 30,000-row UPDATE on a statement-mode
// captured table against the bare table, 3 repetitions in the full run. Spec
// threshold (F-003): at most 3x the bare statement time.
func TestM4Bench_F001Statement30k(t *testing.T) {
	ctx := context.Background()
	reps := 1
	if fullRun() {
		reps = 3
	}
	reps = envInt(t, "HS_BENCH_REPS", reps)
	if reps <= 0 {
		t.Fatalf("reps=%d must be positive", reps)
	}
	t.Logf("machine: %s", bench.MachineInfo())

	pool := newNamedMigratedPool(t, benchNodeID, 2)
	pgSettings, err := postgresSettings(ctx, pool)
	if err != nil {
		t.Fatalf("read postgres settings: %v", err)
	}
	t.Logf("pg settings: %s", pgSettings)
	createStatementTable(t, pool, f001StatementBareTbl)
	createStatementTable(t, pool, f001StatementCapTbl)
	seedStatementTable(t, pool, f001StatementBareTbl)
	seedStatementTable(t, pool, f001StatementCapTbl)
	if err := installStatementCaptureReal(t, pool, f001StatementCapTbl); err != nil {
		t.Fatalf("install statement capture: %v", err)
	}

	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire connection: %v", err)
	}
	defer conn.Release()
	bareUpdate := "UPDATE " + qualifiedTable(f001StatementBareTbl) + " SET qty = qty + 1, amount = amount + 1"
	capUpdate := "UPDATE " + qualifiedTable(f001StatementCapTbl) + " SET qty = qty + 1, amount = amount + 1"

	bareDur := make([]time.Duration, reps)
	capDur := make([]time.Duration, reps)
	for rep := 1; rep <= reps; rep++ {
		if err := truncateTables(ctx, pool, "public.hs_outbox", "public.hs_txn"); err != nil {
			t.Fatalf("truncate outbox rep %d: %v", rep, err)
		}
		start := time.Now()
		if err := execOneTxOn(ctx, conn.Conn(), bareUpdate); err != nil {
			t.Fatalf("bare update rep %d: %v", rep, err)
		}
		bDur := time.Since(start)
		if err := truncateTables(ctx, pool, "public.hs_outbox", "public.hs_txn"); err != nil {
			t.Fatalf("truncate outbox before captured rep %d: %v", rep, err)
		}
		start = time.Now()
		if err := execOneTxOn(ctx, conn.Conn(), capUpdate); err != nil {
			t.Fatalf("captured update rep %d: %v", rep, err)
		}
		cDur := time.Since(start)
		bareDur[rep-1] = bDur
		capDur[rep-1] = cDur
		ratio := float64(cDur) / float64(bDur)
		t.Logf("F001_STATEMENT rows=%d rep=%d bare_ms=%.1f captured_ms=%.1f ratio=%.3f",
			f001StatementRows, rep, float64(bDur.Microseconds())/1000,
			float64(cDur.Microseconds())/1000, ratio)
	}
	ratios := ratiosOf(capDur, bareDur)
	median := medianOf(ratios)
	verdict := bench.VerdictPass
	if median > f001StatementMax {
		verdict = bench.VerdictMiss
	}
	t.Logf("F001_STATEMENT_SUMMARY rows=%d reps=%d median_ratio=%.3f threshold_ratio=%.2f verdict=%s",
		f001StatementRows, reps, median, f001StatementMax, verdict)

	perfMetric(t, "f001_statement_ratio", median, "x", lowerIsBetter, false)

	recordBenchResult(t, bench.Result{
		Threshold: "Statement-mode capture: 30,000-row UPDATE at most 3x the bare statement time (F-003)",
		Measured:  fmt.Sprintf("ratio %.3fx over %d reps; per-rep [%s]; update rows=%d", median, reps, formatRatios(ratios), f001StatementRows),
		Verdict:   verdict,
		Size:      fmt.Sprintf("rows=%d, %d repetitions", f001StatementRows, reps),
		Settings:  benchSettingsLine(pgSettings),
		Date:      todayUTC(),
	})
}

// TestM4Bench_F001CommitTicketCeiling measures capturing single-row INSERT
// commits/s with 1, 8 and 32 parallel committers and reports the ceiling.
// Spec threshold: must exceed 500 commits/s (the ceiling, not the
// single-committer rate, is the target).
func TestM4Bench_F001CommitTicketCeiling(t *testing.T) {
	ctx := context.Background()
	workers := []int{1, 8, 32}
	duration := time.Second
	if fullRun() {
		duration = 5 * time.Second
	}
	reps := 1
	if fullRun() {
		reps = 3
	}
	reps = envInt(t, "HS_BENCH_REPS", reps)
	if reps <= 0 {
		t.Fatalf("reps=%d must be positive", reps)
	}
	t.Logf("machine: %s", bench.MachineInfo())

	pool := newBenchPool(t, ceilingMaxConns)
	pgSettings, err := postgresSettings(ctx, pool)
	if err != nil {
		t.Fatalf("read postgres settings: %v", err)
	}
	t.Logf("pg settings: %s", pgSettings)
	createCaptureTable(t, pool, f001CeilingTbl, true)
	query := singleInsertSQL(f001CeilingTbl)
	args := singleRowArgs()

	medians := make(map[int]float64, len(workers))
	var parts []string
	peak := 0.0
	for _, w := range workers {
		rates := make([]float64, reps)
		for rep := 1; rep <= reps; rep++ {
			commits, elapsed, maxWaiters, rerr := runCeilingWorkers(ctx, t, pool, query, args, w, duration)
			if rerr != nil {
				t.Fatalf("commit ceiling workers=%d rep=%d: %v", w, rep, rerr)
			}
			if commits == 0 || elapsed <= 0 {
				t.Fatalf("commit ceiling workers=%d rep=%d: no commits", w, rep)
			}
			rate := float64(commits) / elapsed.Seconds()
			rates[rep-1] = rate
			t.Logf("F001_CEILING workers=%d rep=%d commits=%d elapsed_s=%.2f commits_per_s=%.1f max_waiters=%d",
				w, rep, commits, elapsed.Seconds(), rate, maxWaiters)
		}
		med := medianOf(rates)
		medians[w] = med
		if med > peak {
			peak = med
		}
		parts = append(parts, fmt.Sprintf("%d workers median %.1f commits/s", w, med))
	}
	verdict := bench.VerdictPass
	if peak <= f001CeilingTarget {
		verdict = bench.VerdictMiss
	}
	t.Logf("F001_CEILING_SUMMARY workers=1,8,32 median_commits_per_s=%.1f,%.1f,%.1f peak=%.1f threshold_gt=%.0f verdict=%s",
		medians[1], medians[8], medians[32], peak, f001CeilingTarget, verdict)

	perfMetric(t, "f001_ceiling_peak_commits_per_s", peak, "commits/s", higherIsBetter, false)

	recordBenchResult(t, bench.Result{
		Threshold: "Commit ticket ceiling: must exceed 500 capturing commits/s",
		Measured:  fmt.Sprintf("%s; peak %.1f commits/s (threshold >%.0f)", joinParts(parts), peak, f001CeilingTarget),
		Verdict:   verdict,
		Size:      fmt.Sprintf("single-row captured INSERT per commit; workers=1,8,32; %s x %d reps each", duration, reps),
		Settings:  benchSettingsLine(pgSettings),
		Date:      todayUTC(),
	})
}

// installStatementCaptureReal installs the generated statement-mode capture
// triggers on table using internal/capture.
func installStatementCaptureReal(t testing.TB, pool *pgxpool.Pool, table string) error {
	t.Helper()
	script, err := capture.Install(capture.Table{
		Schema:  benchSchema,
		Name:    table,
		Channel: "stocktake",
		PKCols:  []string{"id"},
		Mode:    "statement",
	})
	if err != nil {
		return fmt.Errorf("capture.Install: %w", err)
	}
	ctx := context.Background()
	for _, stmt := range script.Functions {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("create capture function: %w", err)
		}
	}
	for _, stmt := range script.Triggers {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("create capture trigger: %w", err)
		}
	}
	if script.NoTruncate != "" {
		if _, err := pool.Exec(ctx, script.NoTruncate); err != nil {
			return fmt.Errorf("create no-truncate trigger: %w", err)
		}
	}
	return nil
}

func runInserts(ctx context.Context, beginner db.TxBeginner, query string, args []any, n int) error {
	for i := 0; i < n; i++ {
		if err := execOneTxOn(ctx, beginner, query, args...); err != nil {
			return fmt.Errorf("insert %d: %w", i+1, err)
		}
	}
	return nil
}

func runInsertsParallel(ctx context.Context, conns []*pgxpool.Conn, query string, args []any, counts []int) error {
	if len(conns) != len(counts) {
		return fmt.Errorf("parallel inserts: %d connections for %d counts", len(conns), len(counts))
	}
	start := make(chan struct{})
	errCh := make(chan error, len(conns))
	var wg sync.WaitGroup
	for i := range conns {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			if err := runInserts(ctx, conns[idx].Conn(), query, args, counts[idx]); err != nil {
				errCh <- fmt.Errorf("worker %d: %w", idx, err)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return err
		}
	}
	return nil
}

func ratiosOf(captured, bare []time.Duration) []float64 {
	n := len(captured)
	if len(bare) < n {
		n = len(bare)
	}
	out := make([]float64, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, float64(captured[i])/float64(bare[i]))
	}
	return out
}

func medianOf(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := make([]float64, len(vals))
	copy(cp, vals)
	sort.Float64s(cp)
	return cp[len(cp)/2]
}

func formatRatios(vals []float64) string {
	parts := make([]string, len(vals))
	for i, v := range vals {
		parts[i] = fmt.Sprintf("%.3fx", v)
	}
	return strings.Join(parts, ", ")
}

func joinParts(parts []string) string {
	return strings.Join(parts, "; ")
}
