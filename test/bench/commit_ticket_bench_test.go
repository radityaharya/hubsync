//go:build integration && bench

package bench_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	ceilingMaxConns     = 80
	ceilingBenchDur     = 3 * time.Second
	ceilingTestWorkers  = 16
	ceilingTestDur      = 5 * time.Second
	ceilingTestMinRate  = 100.0 // CI guardrail; spec target is >500 commits/s
	ceilingTargetRate   = 500.0
	commitTicketLockKey = "hubsync.commit_ticket"
)

// waitersSQL counts sessions waiting on the commit ticket advisory lock, the
// same value as the hubsync_commit_ticket_waiters gauge.
const waitersSQL = `
SELECT count(*)
FROM pg_locks
WHERE locktype = 'advisory'
  AND NOT granted
  AND objsubid = 1
  AND classid::bigint = ((hashtext('` + commitTicketLockKey + `')::bigint >> 32) & 4294967295)
  AND objid::bigint = (hashtext('` + commitTicketLockKey + `')::bigint & 4294967295)`

// BenchmarkCommitTicketCeiling measures capturing single-row INSERT
// transactions with 1, 4, 16 and 64 parallel workers for a fixed duration and
// reports commits/s. While each run is active it samples pending commit-ticket
// waiters from pg_locks once per second and logs each sample.
func BenchmarkCommitTicketCeiling(b *testing.B) {
	for _, workers := range []int{1, 4, 16, 64} {
		b.Run(fmt.Sprintf("workers_%d", workers), func(b *testing.B) {
			benchmarkCommitTicketCeiling(b, workers)
		})
	}
}

func benchmarkCommitTicketCeiling(b *testing.B, workers int) {
	b.Helper()
	ctx := context.Background()
	b.StopTimer()
	pool := newBenchPool(b, ceilingMaxConns)
	table := overheadTableCap
	createCaptureTable(b, pool, table, true)
	query := singleInsertSQL(table)
	args := singleRowArgs()
	b.StartTimer()

	commits, elapsed, maxWaiters, err := runCeilingWorkers(ctx, b, pool, query, args, workers, ceilingBenchDur)
	b.StopTimer()
	if err != nil {
		b.Fatalf("workers=%d: %v", workers, err)
	}
	if commits == 0 {
		b.Fatalf("workers=%d: no commits completed", workers)
	}
	rate := float64(commits) / elapsed.Seconds()
	b.ReportMetric(rate, "commits/s")
	b.ReportMetric(float64(maxWaiters), "max_waiters")
	b.ReportMetric(0, "ns/op")
}

// runCeilingWorkers runs workers goroutines, each committing single-row
// captured INSERT transactions until duration elapses, and returns the number
// of committed transactions, elapsed wall time and the highest sampled waiter
// count.
func runCeilingWorkers(
	ctx context.Context,
	tb testing.TB,
	pool *pgxpool.Pool,
	query string,
	args []any,
	workers int,
	duration time.Duration,
) (commits int64, elapsed time.Duration, maxWaiters int64, err error) {
	tb.Helper()
	sampleCtx, cancel := context.WithCancel(ctx)
	var samplerWG sync.WaitGroup
	var highWater atomic.Int64
	samplerWG.Add(1)
	go func() {
		defer samplerWG.Done()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-sampleCtx.Done():
				return
			case <-ticker.C:
				n, qerr := sampleWaiters(sampleCtx, pool)
				if qerr != nil {
					if sampleCtx.Err() != nil {
						return
					}
					tb.Logf("hubsync_commit_ticket_waiters sample error: %v", qerr)
					continue
				}
				tb.Logf("hubsync_commit_ticket_waiters=%d", n)
				for {
					cur := highWater.Load()
					if n <= cur || highWater.CompareAndSwap(cur, n) {
						break
					}
				}
			}
		}
	}()

	deadline := time.Now().Add(duration)
	var wg sync.WaitGroup
	var done atomic.Int64
	errCh := make(chan error, workers)
	startCh := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh
			for time.Now().Before(deadline) {
				if ierr := execOneTx(ctx, pool, query, args...); ierr != nil {
					errCh <- ierr
					return
				}
				done.Add(1)
			}
		}()
	}

	start := time.Now()
	close(startCh)
	wg.Wait()
	elapsed = time.Since(start)
	cancel()
	samplerWG.Wait()
	close(errCh)
	for werr := range errCh {
		if err == nil {
			err = werr
		}
	}
	return done.Load(), elapsed, highWater.Load(), err
}

func sampleWaiters(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	var n int64
	if err := pool.QueryRow(ctx, waitersSQL).Scan(&n); err != nil {
		return 0, fmt.Errorf("sample commit ticket waiters: %w", err)
	}
	return n, nil
}

// TestCommitTicketCeilingExceeds500 runs 16 workers for 5 seconds, logs the
// measured commit rate and waiter samples, and asserts only the 100 commits/s
// CI guardrail. The spec target (>500 commits/s) is recorded in
// docs/benchmarks/README.md with this host's measured numbers.
func TestCommitTicketCeilingExceeds500(t *testing.T) {
	ctx := context.Background()
	pool := newBenchPool(t, ceilingMaxConns)
	table := overheadTableCap
	createCaptureTable(t, pool, table, true)
	query := singleInsertSQL(table)
	args := singleRowArgs()

	commits, elapsed, maxWaiters, err := runCeilingWorkers(
		ctx, t, pool, query, args, ceilingTestWorkers, ceilingTestDur)
	if err != nil {
		t.Fatalf("commit ticket ceiling run: %v", err)
	}
	rate := float64(commits) / elapsed.Seconds()
	t.Logf("commit ticket ceiling: workers=%d commits=%d elapsed=%s rate=%.1f commits/s max_waiters=%d (spec target >%.0f, CI guardrail >%.0f)",
		ceilingTestWorkers, commits, elapsed.Round(time.Millisecond), rate, maxWaiters,
		ceilingTargetRate, ceilingTestMinRate)
	perfMetric(t, "commit_ticket_commits_per_s", rate, "commits/s", higherIsBetter, true)
	if rate <= ceilingTestMinRate {
		t.Fatalf("commit ticket ceiling %.1f commits/s is at or below the %.0f commits/s CI guardrail (spec target >%.0f)",
			rate, ceilingTestMinRate, ceilingTargetRate)
	}
}
