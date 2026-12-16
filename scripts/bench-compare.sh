#!/usr/bin/env bash
# Compare benchmark output against a stored baseline; fail on >10% regression.
# Usage: bench-compare.sh [new-bench-output]
# Env:   BENCH_BASELINE (default baseline/bench.txt)
#        BENCH_MAX_REGRESSION_PCT (default 10)
set -euo pipefail

new=${1:-bench.out}
baseline=${BENCH_BASELINE:-baseline/bench.txt}
max_pct=${BENCH_MAX_REGRESSION_PCT:-10}

if ! command -v benchstat >/dev/null 2>&1; then
  echo "TODO: benchstat is not installed; skipping benchmark regression comparison."
  echo "      Install golang.org/x/perf/cmd/benchstat to enforce the ${max_pct}% threshold."
  exit 0
fi

if [ ! -s "$baseline" ]; then
  echo "TODO: no benchmark baseline at $baseline yet; skipping regression comparison."
  echo "      Record one by committing benchstat output to $baseline."
  exit 0
fi

if [ ! -s "$new" ]; then
  echo "ERROR: benchmark output $new is missing or empty" >&2
  exit 1
fi

report=$(mktemp)
trap 'rm -f "$report"' EXIT

benchstat "$baseline" "$new" | tee "$report"

# Benchstat delta columns look like "+12.34%" for regressions, "-4.56%" for
# improvements and "~" when the change is not significant. Any positive delta
# above the threshold fails the gate.
if awk -v max="$max_pct" '
  match($0, /\+[0-9]+(\.[0-9]+)?%/) {
    s = substr($0, RSTART + 1, RLENGTH - 2)
    if (s + 0 > max + 0) {
      print "REGRESSION: " s "% (limit " max "%): " $0
      bad = 1
    }
  }
  END { exit bad ? 1 : 0 }
' "$report"; then
  echo "bench-compare: no regression over ${max_pct}%"
else
  echo "bench-compare: benchmark regressed by more than ${max_pct}%" >&2
  exit 1
fi
