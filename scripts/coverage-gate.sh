#!/usr/bin/env bash
# Coverage gate for spec section 12: line coverage >= COVERAGE_MIN% (default 85)
# on internal/outbox, internal/apply, internal/wire, internal/route, internal/capture.
# Packages with no non-test Go files yet are skipped with a printed note.
#
# Most of outbox, apply and route is only exercised by integration tests, so the
# gate runs with -tags integration (needs Docker, or HS_PG_DSN for a shared
# server: see `make itest-shared`). `-coverpkg` attributes coverage from other
# packages' tests (for example the hub and agent tests drive apply and outbox).
#
# Usage: coverage-gate.sh [package-dir ...]
# Env:   COVERAGE_MIN (default 85), HS_PG_DSN (optional shared Postgres)
set -euo pipefail

# go.mod needs a newer toolchain than the system go; pin it so `go tool cover`
# is built with the same version as the compiler.
export GOTOOLCHAIN="${GOTOOLCHAIN:-$(awk '/^go /{print "go" $2}' go.mod)}"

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
  if ! go test -count=1 -tags integration -coverprofile="$profile" -coverpkg="./$dir" "./$dir/..." >"$tmpdir/test.out" 2>&1; then
    echo "FAIL $pkg: go test failed" >&2; tail -15 "$tmpdir/test.out" >&2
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
