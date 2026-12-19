---
name: hubsync-perf
description: Use when measuring, benchmarking or claiming a performance change in Hubsync, when the Benchmarks workflow or its PR comment fails or looks odd, or when adding a performance guardrail. Explains the PERF line format, the history on the perf-data branch, the 25% regression gate and the fixed guardrail limits.
---

# Performance in Hubsync

## Where numbers come from

Benchmarks run on GitHub-hosted runners through `.github/workflows/bench.yml`. Laptops and dev boxes are too noisy and too different to compare; a number measured there is a hint, not a result. Say "measured on a GitHub runner" or "measured locally, not comparable" every time you quote one.

Run it: Actions tab, Benchmarks, "Run workflow", or `gh workflow run bench.yml --ref <branch>`. It also runs on PRs and on pushes to `main`.

## How it tracks regressions

- Guardrail tests (`make bench-check`, build tags `integration bench`; files in `test/bench/` and `internal/apply/`) log lines like
  `PERF name=capture_row_ratio value=2.9 unit=x better=lower gate=true`.
  Use `perfMetric` in `test/bench/helpers_test.go` to emit them.
- `test/bench/cmd/perfreport` compares each metric to the **median of the last 10 `main` runs**, needs **3 runs** of history before judging, and fails the check when a metric with `gate=true` is **more than 25% worse**. Runs recorded under the old name `refs/heads/m0` still count.
- History is JSON lines in `history.jsonl` on the `perf-data` branch, appended only by pushes (or manual runs) on `main`. Do not edit that branch by hand.
- The report goes to the job summary and one PR comment, updated in place (marker `<!-- hubsync-perfreport -->`). While history is short the comment says "building the baseline (n of 3)" and nothing can fail on it.

## Fixed guardrails (absolute limits, not history based)

| Metric | Limit | Why this number |
| --- | --- | --- |
| `capture_row_ratio` (row capture vs plain insert), median of 5 alternating rounds | at most 3.75x | The spec target is 3x on a quiet host. The same unchanged code measured 2.65x to 3.32x on runners, so 3.75x keeps real regressions visible without flaking. |
| `hs_applying_vs_flag_only` | at most 1.5x | Migration 00011 made `hs_applying()` inlinable: measured 1.03x to 1.24x, and about 7.7x faster than the table lookup before. |
| `apply_fast_vs_pipelined_seq_speedup` (fast vs sequential) | at least 1.0x (measured 1.2x on CI, 1.4x locally; a 1.2x floor failed at 1.197x) | Renamed from `apply_fast_path_speedup` when the sequential path started pipelining row statements (SendBatch): the old history compared against a 6x slower reference. GitHub runner: sequential 7.6k to 48.1k rows/s, fast path 59.9k rows/s, speedup 1.25x. |
| `commit_ticket_overhead_ratio` | history-gated at 25% | Median of 3 alternating rounds of 16 workers: deferred-lock bare insert rate divided by captured commit-ticket rate. Self-normalized so shared runner VM speed does not trip the gate. |
| `commit_ticket_commits_per_s` | above 100 (fixed) | Informational in `perfreport`: raw commits/s varies >2x across GitHub runner VMs, so only the fixed >100 guardrail fails on it. |

Do not loosen a limit to make a red run green. First find out whether the code got slower or the runner was noisy: run the workflow twice more. Change a limit only with the measurements in the commit message.

## Writing a good measurement

- Compare two things in the same test, in the same process, alternating rounds, and report the ratio or the median. Never an absolute time on a shared runner as a hard gate unless it has a wide margin.
- Warm up first (connections, plan cache, `ANALYZE`).
- Report what was measured and what was not: row mode vs statement mode, one table vs many, rows per transaction.
- Record the result in `docs/benchmarks/RESULTS.md` with the date, runner type and PG version when it changes a claim in the spec.

## Known gaps

Hub apply throughput measured 8,554 rows/s against the 10,000 target (`docs/benchmarks/RESULTS.md`). Nothing has run on production-class hardware; do not size a 100-store stocktake night from runner numbers. The 72-hour soak (`make soak`, `docs/runbooks/soak.md`) has never run, and GitHub jobs stop at 6 hours.
