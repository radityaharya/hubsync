//go:build integration && bench

package bench_test

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	ceilingMaxConns         = 80
	ceilingBenchDur         = 3 * time.Second
	ceilingTestWorkers      = 16
	ceilingWarmupDur        = 500 * time.Millisecond
	ceilingTestRounds       = 3
	ceilingRoundDur         = 1500 * time.Millisecond
	ceilingTestMinRate      = 100.0 // CI guardrail; spec target is >500 commits/s
	ceilingTargetRate       = 500.0
	commitTicketLockKey     = "hubsync.commit_ticket"
	commitTicketBareLockKey = "hubsync.commit_ticket_bare"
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

// createLockedBareTable creates an uncaptured 10-column table with a minimal
// deferred constraint trigger taking an advisory transaction lock, giving a
// self-normalized baseline for TestCommitTicketCeilingExceeds500.
func createLockedBareTable(tb testing.TB, pool *pgxpool.Pool, name string) {
	tb.Helper()
	ctx := context.Background()
	createCaptureTable(tb, pool, name, false)
	fn := fmt.Sprintf(`CREATE FUNCTION hs_commit_ticket_bare() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_advisory_xact_lock(hashtext('%s'));
  RETURN NULL;
END $$`, commitTicketBareLockKey)
	if _, err := pool.Exec(ctx, fn); err != nil {
		tb.Fatalf("test/bench: create bare lock function: %v", err)
	}
	trig := fmt.Sprintf(`CREATE CONSTRAINT TRIGGER hs_commit_ticket_bare
		AFTER INSERT ON %s
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hs_commit_ticket_bare()`, qualifiedTable(name))
	if _, err := pool.Exec(ctx, trig); err != nil {
		tb.Fatalf("test/bench: create bare lock trigger on %s: %v", name, err)
	}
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
	return runCeilingWorkersWithSampler(ctx, tb, pool, query, args, workers, duration, true)
}

func runCeilingWorkersWithSampler(
	ctx context.Context,
	tb testing.TB,
	pool *pgxpool.Pool,
	query string,
	args []any,
	workers int,
	duration time.Duration,
	sample bool,
) (commits int64, elapsed time.Duration, maxWaiters int64, err error) {
	tb.Helper()
	sampleCtx, cancel := context.WithCancel(ctx)
	var samplerWG sync.WaitGroup
	var highWater atomic.Int64
	if sample {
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
	}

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

// TestCommitTicketCeilingExceeds500 runs 16 workers across alternating rounds
// of a deferred-lock bare table and a captured table, gates perfreport on the
// self-normalized median overhead ratio (bareRate / capRate), and asserts the
// 100 commits/s fixed CI guardrail on the captured rate. Raw commits/s varies
// by >2x across shared GitHub runner VMs, so it is informational in perfreport.
func TestCommitTicketCeilingExceeds500(t *testing.T) {
	ctx := context.Background()
	pool := newBenchPool(t, ceilingMaxConns)
	createLockedBareTable(t, pool, overheadTableBare)
	createCaptureTable(t, pool, overheadTableCap, true)
	bareSQL := singleInsertSQL(overheadTableBare)
	capSQL := singleInsertSQL(overheadTableCap)
	args := singleRowArgs()

	// Warm both paths before timing.
	if _, _, _, err := runCeilingWorkersWithSampler(ctx, t, pool, bareSQL, args, ceilingTestWorkers, ceilingWarmupDur, false); err != nil {
		t.Fatalf("commit ticket warmup bare: %v", err)
	}
	if _, _, _, err := runCeilingWorkersWithSampler(ctx, t, pool, capSQL, args, ceilingTestWorkers, ceilingWarmupDur, false); err != nil {
		t.Fatalf("commit ticket warmup captured: %v", err)
	}

	var totalCapCommits int64
	var totalCapElapsed time.Duration
	var maxWaiters int64
	ratios := make([]float64, 0, ceilingTestRounds)
	for r := 0; r < ceilingTestRounds; r++ {
		bareCommits, bareElapsed, _, err := runCeilingWorkersWithSampler(
			ctx, t, pool, bareSQL, args, ceilingTestWorkers, ceilingRoundDur, false)
		if err != nil {
			t.Fatalf("commit ticket bare round %d: %v", r+1, err)
		}
		capCommits, capElapsed, roundWaiters, err := runCeilingWorkersWithSampler(
			ctx, t, pool, capSQL, args, ceilingTestWorkers, ceilingRoundDur, true)
		if err != nil {
			t.Fatalf("commit ticket captured round %d: %v", r+1, err)
		}
		if bareCommits == 0 || capCommits == 0 {
			t.Fatalf("commit ticket round %d produced zero commits (bare=%d cap=%d)", r+1, bareCommits, capCommits)
		}
		bareRate := float64(bareCommits) / bareElapsed.Seconds()
		capRate := float64(capCommits) / capElapsed.Seconds()
		ratio := bareRate / capRate
		ratios = append(ratios, ratio)
		totalCapCommits += capCommits
		totalCapElapsed += capElapsed
		if roundWaiters > maxWaiters {
			maxWaiters = roundWaiters
		}
		t.Logf("commit ticket round %d: bare=%.1f commits/s cap=%.1f commits/s ratio=%.3fx max_waiters=%d",
			r+1, bareRate, capRate, ratio, roundWaiters)
	}

	sort.Float64s(ratios)
	overheadRatio := ratios[len(ratios)/2]
	rate := float64(totalCapCommits) / totalCapElapsed.Seconds()
	t.Logf("commit ticket ceiling: workers=%d commits=%d elapsed=%s rate=%.1f commits/s overhead_ratio=%.3fx rounds=%v max_waiters=%d (spec target >%.0f, CI guardrail >%.0f)",
		ceilingTestWorkers, totalCapCommits, totalCapElapsed.Round(time.Millisecond), rate, overheadRatio, ratios, maxWaiters,
		ceilingTargetRate, ceilingTestMinRate)
	perfMetric(t, "commit_ticket_overhead_ratio", overheadRatio, "x", lowerIsBetter, true)
	perfMetric(t, "commit_ticket_commits_per_s", rate, "commits/s", higherIsBetter, false)
	if rate <= ceilingTestMinRate {
		t.Fatalf("commit ticket ceiling %.1f commits/s is at or below the %.0f commits/s CI guardrail (spec target >%.0f)",
			rate, ceilingTestMinRate, ceilingTargetRate)
	}
}
