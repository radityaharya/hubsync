#!/usr/bin/env bash
# Coverage gate for spec section 12: line coverage >= COVERAGE_MIN% (default 85)
# on internal/outbox, internal/apply, internal/wire, internal/route, internal/capture.
# Packages with no non-test Go files yet are skipped with a printed note.
#
# Usage: coverage-gate.sh [package-dir ...]
# Env:   COVERAGE_MIN (default 85)
set -euo pipefail

COVERAGE_MIN="${COVERAGE_MIN:-85}"
if [ "$#" -gt 0 ]; then
  packages=("$@")
else
  packages=(internal/outbox internal/apply internal/wire internal/route internal/capture)
fi

tmpdir=$(mktemp -d)
trap 'rm -rf "$tmpdir"' EXIT

status=0
for pkg in "${packages[@]}"; do
  dir="${pkg#./}"
  dir="${dir%/}"
  if [ ! -d "$dir" ] || [ -z "$(find "$dir" -maxdepth 1 -type f -name '*.go' ! -name '*_test.go' -print -quit)" ]; then
    echo "SKIP $pkg (no non-test Go files yet)"
    continue
  fi

  profile="$tmpdir/$(printf '%s' "$dir" | tr '/.' '__').cover"
  if ! go test -count=1 -coverprofile="$profile" "./$dir" >/dev/null; then
    echo "FAIL $pkg: go test failed" >&2
    status=1
    continue
  fi

  pct=$(go tool cover -func="$profile" | awk '/^total:/ { gsub(/%/, "", $NF); print $NF }')
  if [ -z "$pct" ]; then
    echo "FAIL $pkg: could not read coverage total" >&2
    status=1
    continue
  fi

  if awk -v pct="$pct" -v min="$COVERAGE_MIN" 'BEGIN { exit !(pct + 0 >= min + 0) }'; then
    echo "OK $pkg: ${pct}% coverage (min ${COVERAGE_MIN}%)"
  else
    echo "FAIL $pkg: ${pct}% coverage below minimum ${COVERAGE_MIN}%" >&2
    status=1
  fi
done

exit "$status"
