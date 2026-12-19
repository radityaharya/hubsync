//go:build integration && bench

package apply_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"hubsync/internal/apply"
	"hubsync/internal/wire"
)

// TestApply_FastPathThroughput is a performance assertion (fast path no slower than
// the pipelined sequential path on 100,000 single-statement rows, the sequential
// path's best case; the ratio is also gated against history by perfreport). It needs a quiet machine, so it builds only
// with -tags 'integration bench' and runs in the Benchmarks workflow, not in
// make itest.
func TestApply_FastPathThroughput(t *testing.T) {
	if testing.Short() {
		t.Skip("throughput test applies 100,000 rows twice")
	}
	const n = 100000
	pool := setupPerfDB(t)
	body := buildPerfBatch(t, batchID1, n)

	aSeq := newPerfApplier(t, pool, true)
	start := time.Now()
	res, err := aSeq.Apply(context.Background(), testPeer, wire.NewDecoder(bytes.NewReader(body)))
	seqDur := time.Since(start)
	if err != nil {
		t.Fatalf("sequential apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("sequential result = %q", res)
	}
	if p := aSeq.LastPath(); p != "sequential" {
		t.Fatalf("sequential LastPath = %q", p)
	}

	mustExec(t, pool, `TRUNCATE app.perf`)
	mustExec(t, pool, `TRUNCATE hs_applied_batch`)

	aFast := newPerfApplier(t, pool, false)
	start = time.Now()
	res, err = aFast.Apply(context.Background(), testPeer, wire.NewDecoder(bytes.NewReader(body)))
	fastDur := time.Since(start)
	if err != nil {
		t.Fatalf("fast apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("fast result = %q", res)
	}
	if p := aFast.LastPath(); p != "fast" {
		t.Fatalf("fast LastPath = %q, want fast", p)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.perf`); got != n {
		t.Fatalf("perf count = %d, want %d", got, n)
	}

	seqRate := float64(n) / seqDur.Seconds()
	fastRate := float64(n) / fastDur.Seconds()
	t.Logf("100k rows: sequential %.0f rows/s (%s), fast %.0f rows/s (%s), speedup %.1fx",
		seqRate, seqDur, fastRate, fastDur, fastRate/seqRate)
	// PERF lines are read by test/bench/cmd/perfreport.
	t.Logf("PERF name=apply_fast_vs_pipelined_seq_speedup value=%.6g unit=x better=higher gate=true", fastRate/seqRate)
	t.Logf("PERF name=apply_fast_path_rows_per_s value=%.6g unit=rows/s better=higher gate=false", fastRate)
	t.Logf("PERF name=apply_sequential_rows_per_s value=%.6g unit=rows/s better=higher gate=false", seqRate)
	if fastRate < seqRate {
		t.Fatalf("fast path %.0f rows/s < sequential %.0f rows/s", fastRate, seqRate)
	}
}
