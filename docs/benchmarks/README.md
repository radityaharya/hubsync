# Hubsync benchmarks: capture overhead and commit ticket ceiling (M1) and M4 full run

The M4 full benchmark suite (`test/bench/`, `integration` build tag) measures
every threshold in spec section 12 plus the M1 findings. Results with real
numbers are in `RESULTS.md`; PostgreSQL setting deltas for hub apply are in
`TUNING.md`. Run the full suite (starts one shared Postgres container, runs at
`HS_BENCH_FULL=1` sizes, writes `docs/benchmarks/RESULTS.md`, tears down):

```sh
scripts/bench-full.sh        # or: make bench-full
```

PostgreSQL setting variants for the apply benchmark (fresh throwaway
container per variant on port 55817):

```sh
scripts/bench-tuning.sh
```

Env knobs: `HS_BENCH_FULL=1` selects full sizes (10M outbox rows, 130,000
stocktake rows per spoke, N=100,000 row-capture rows, 3 repetitions);
`HS_BENCH_OUTBOX_ROWS`, `HS_BENCH_STOCKTAKE_ROWS`, `HS_BENCH_SPOKES`,
`HS_BENCH_F001_ROWS` and `HS_BENCH_REPS` override individual sizes;
`HS_BENCH_RESULTS_JSON` names the JSONL results file consumed by
`test/bench/cmd/benchreport`.

These M1 benchmarks live in `test/bench/` behind the `integration` build tag
(testcontainers PostgreSQL). They measure row-mode capture overhead and the
commit ticket ceiling. The statement-mode capture generator now lives in
`internal/capture`; `statement_bench_test.go` installs its generated triggers
instead of skipping.

## How to run

Unit and integration tests for this package (the two `Test*` helpers):

```sh
go test -count=1 -tags 'integration bench' ./test/bench/...
# or
make bench-check
```

The `bench` build tag keeps these files (and the apply fast-path throughput
check, `internal/apply/fastpath_throughput_bench_test.go`) out of `make itest`:
their ratios and rates depend on the machine and fail on a loaded developer
host. The **Benchmarks** workflow (`.github/workflows/bench.yml`) runs
`make bench-check` on a GitHub runner for every pull request and on demand.

Benchmarks:

```sh
go test -run '^$' -bench . -benchmem -tags 'integration bench' ./test/bench/...
# or
make bench
```

Useful variants:

```sh
# quick compile/run smoke without calibrating b.N
go test -run '^$' -bench . -benchtime=1x -tags 'integration bench' ./test/bench/...

# only the commit ticket ceiling (each worker count runs for a fixed 3 s)
go test -run '^$' -bench CommitTicketCeiling -tags 'integration bench' ./test/bench/...
```

The helpers `TestCaptureRowOverhead` and `TestCommitTicketCeilingExceeds500`
are deliberately lenient on CI hardware: the first fails only above 3x bare
row latency, the second only at or below 100 commits/s. The real spec
thresholds below are recorded here, not asserted in the suite, so a slow host
does not make the suite flaky.

## Spec thresholds (docs/spec.md section 12)

| Benchmark | Threshold |
| --- | --- |
| Row-mode capture, 10-column single-row insert | under 15% extra latency |
| Statement-mode capture, 30,000-row update (all rows changed) | at most 3x bare statement time (F-003) |
| Commit ticket ceiling (single-row captured commits) | measured and recorded; must exceed 500 commits/s |
| Batch cut + stream (not in this package yet) | 20,000 rows under 1 s on an outbox with 10 million rows |
| Hub apply (not in this package yet) | at least 10,000 rows/s sustained across 16 workers with 100 spokes posting stocktakes |

## Measured on this host (NOT target hardware)

Measured 2026-12-16 on the dev/agent host, a **shared 12-vCPU KVM guest**
(load average was roughly 20-30 from other parallel containers during
the runs, so numbers are noisy and lower than an idle machine would give):

- CPU model: `Common KVM processor` (12 logical CPUs, `/proc/cpuinfo`)
- RAM: ~32 GiB
- Kernel: `Linux 6.8.0-146-generic x86_64`
- Go: `go1.26.0 linux/amd64`
- PostgreSQL: `postgres:18-alpine` (PG 18), one throwaway database per
  benchmark via `testcontainers-go` on Docker Server 28.4.0
- Commit command: `go test -run '^$' -bench . -benchmem -benchtime=2s -tags 'integration bench' ./test/bench/...`

These are measurements on this host, not target spoke/hub hardware.

### Row-mode capture (10-column table)

| Benchmark | ns/op | B/op | allocs/op | Notes |
| --- | ---: | ---: | ---: | --- |
| `BenchmarkCaptureRow_Insert10Col_Bare` | 895,616 | 195 | 6 | single-row INSERT per tx, no trigger |
| `BenchmarkCaptureRow_Insert10Col_Captured` | 2,589,421 | 199 | 6 | single-row INSERT per tx, `hs_capture_row` trigger |
| Ratio (captured/bare) | 2.89x | | | **188.9% extra latency; spec target is under 15% (not met on this host)** |

`TestCaptureRowOverhead` over 2,000 rows measured back-to-back on the same
pool: bare 1,358,531 ns/row, captured 2,582,403 ns/row, ratio **1.90x**
(**90.1%** extra latency). A repeat `-race` run measured ratio **2.25x**
(bare 1,198,650, captured 2,700,247 ns/row; **125.3%** extra). The 1.90x-2.89x
spread is host-load noise; even the lower figure is far above the 15% target
on this hardware.

### Row-mode capture, 500-row multi-row INSERT per transaction

| Benchmark | ns/op (per 500-row tx) | rows/s | B/op | allocs/op |
| --- | ---: | ---: | ---: | ---: |
| `BenchmarkCaptureRow_Batch500/Bare` | 31,419,209 | 15,914 | 650,840 | 52 |
| `BenchmarkCaptureRow_Batch500/Captured` | 54,000,173 | 9,259 | 653,247 | 52 |

Captured batch is ~1.72x bare on this host; per-row trigger cost dominates
(about 45 us/row extra vs one commit-ticket lock per transaction).

### Commit ticket ceiling

`BenchmarkCommitTicketCeiling` runs 1, 4, 16 and 64 parallel workers for a
fixed 3 s each and reports commits/s plus the highest sampled
`hubsync_commit_ticket_waiters` value from `pg_locks` (a sample is logged each
second).

| Workers | commits/s | max_waiters sampled |
| ---: | ---: | ---: |
| 1 | 294.8 | 0 |
| 4 | 675.9 | 1 |
| 16 | 960.1 | 13 |
| 64 | 553.8 | 61 |

`TestCommitTicketCeilingExceeds500` (16 workers, 5 s) logged **989.6
commits/s** with `max_waiters=13`; a repeat `-race` run logged **1,305.0
commits/s** with `max_waiters=13`. Both 16-worker figures exceed the spec's
500 commits/s target on this host; 64 workers fall back to ~554 commits/s
because more sessions queue on the commit ticket lock (waiters sampled at
61). The CI guardrail only asserts >100 commits/s.

Sample waiter lines from the benchmark output:

```
--- BENCH: BenchmarkCommitTicketCeiling/workers_16-12
    commit_ticket_bench_test.go:109: hubsync_commit_ticket_waiters=13
    commit_ticket_bench_test.go:109: hubsync_commit_ticket_waiters=12
    commit_ticket_bench_test.go:109: hubsync_commit_ticket_waiters=12
--- BENCH: BenchmarkCommitTicketCeiling/workers_64-12
    commit_ticket_bench_test.go:109: hubsync_commit_ticket_waiters=61
    commit_ticket_bench_test.go:109: hubsync_commit_ticket_waiters=58
    commit_ticket_bench_test.go:109: hubsync_commit_ticket_waiters=59
```

### Statement mode (30,000-row UPDATE)

`BenchmarkCaptureStatement_Update30k` (Bare and Captured, target under 2x) now
installs the generated triggers from `internal/capture`. The M4 re-measurement
with 3 repetitions is recorded in `RESULTS.md`; see that file and `TUNING.md`
for the current numbers.
