#!/usr/bin/env bash
# Run every M4 benchmark/measurement at full stocktake-night size against one
# shared Postgres container and render docs/benchmarks/RESULTS.md.
#
# Env: HS_PG_PORT (default 55814), KEEP=1 leaves the container running,
#      HS_BENCH_RESULTS_JSON overrides the JSONL results file.
set -euo pipefail
cd "$(dirname "$0")/.."

port="${HS_PG_PORT:-55814}"
export HS_PG_PORT="$port"
export HS_BENCH_FULL=1
# 13M hub-apply rows plus a 10M-row outbox exceed the 2g default tmpfs.
export HS_PG_TMPFS_SIZE="${HS_PG_TMPFS_SIZE:-12g}"

tmp_results=""
if [ -z "${HS_BENCH_RESULTS_JSON:-}" ]; then
  tmp_results="$(mktemp "${TMPDIR:-/tmp}/hubsync-bench-results.XXXXXX.jsonl")"
  : > "$tmp_results"
  export HS_BENCH_RESULTS_JSON="$tmp_results"
fi
results="$HS_BENCH_RESULTS_JSON"

cleanup() {
  if [ -n "$tmp_results" ]; then
    rm -f "$tmp_results"
  fi
  if [ "${KEEP:-}" != 1 ]; then
    scripts/itest-shared.sh down >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

dsn="$(scripts/itest-shared.sh up)"
export HS_PG_DSN="$dsn"
echo "bench-full: postgres $dsn"
echo "bench-full: results $results"

echo "bench-full: F-001 row capture, statement 30k update, commit ticket ceiling"
go test -count=1 -v -timeout 12h -tags 'integration bench' \
  -run '^TestM4Bench_(F001RowCapture|F001Statement30k|F001CommitTicketCeiling)$' \
  ./test/bench/

echo "bench-full: batch cut 20k rows on 10M outbox and hub apply 100 spokes"
go test -count=1 -v -timeout 12h -tags 'integration bench' -run '^$' \
  -bench '^(BenchmarkBatchCut20k_Outbox10M|BenchmarkHubApply_16Workers_100Spokes)$' \
  -benchtime=1x ./test/bench/

go run ./test/bench/cmd/benchreport -in "$results" -out docs/benchmarks/RESULTS.md
echo "bench-full: wrote docs/benchmarks/RESULTS.md"
