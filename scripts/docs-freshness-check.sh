#!/usr/bin/env bash
# Check docs facts that drift silently:
#   1. migration files and numeric migration ids referenced in docs exist in
#      migrations/, and a "current" schema-version claim matches the newest
#      migration;
#   2. hubsync_* metric names mentioned in docs exist as metric names in
#      non-test Go code, and every metric descriptor declared in
#      internal/metrics appears somewhere in the docs;
#   3. every --flag used in a `hubsync ...` command shown in the docs appears
#      in docs/cli.md (which gen-cli-docs.sh --check verifies against --help).
# Dependency-free: bash, awk, grep, find, sed, comm, sort.
# Usage: scripts/docs-freshness-check.sh
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$root"

fail=0
docs=()
for f in README.md CHANGELOG.md deploy/seed/README.md; do
  [ -f "$f" ] && docs+=("$f")
done
while IFS= read -r f; do
  docs+=("$f")
done < <(find docs -type f -name '*.md' | sort)

# ---- 1. Migrations ---------------------------------------------------------
mapfile -t mig_files < <(find migrations -maxdepth 1 -type f -name '*.sql' -printf '%f\n' | sort)
mapfile -t mig_ids < <(printf '%s\n' "${mig_files[@]}" | sed -nE 's/^([0-9]{5})_.*/\1/p' | sort -u)
latest_mig=${mig_ids[-1]}
latest_num=$(printf '%s\n' "$latest_mig" | sed 's/^0*//')

for f in "${docs[@]}"; do
  # Full migration filenames such as 00003_capture_functions.sql.
  while IFS= read -r name; do
    [ -n "$name" ] || continue
    if [ ! -f "migrations/$name" ]; then
      echo "FAIL $f references missing migration file: $name" >&2
      fail=1
    fi
  done < <(grep -oE '[0-9]{5}_[A-Za-z0-9_]+\.sql' "$f" || true)

  # Bare five-digit migration ids such as "migration 00007".
  while IFS= read -r id; do
    [ -n "$id" ] || continue
    if ! printf '%s\n' "${mig_ids[@]}" | grep -qx -- "$id"; then
      echo "FAIL $f references missing migration id: $id" >&2
      fail=1
    fi
  done < <(grep -oE '\b0[0-9]{4}\b' "$f" || true)

  # A claim about the current tree's schema version must be the newest one.
  while IFS= read -r n; do
    [ -n "$n" ] || continue
    n_num=$(printf '%s\n' "$n" | sed 's/^0*//')
    if [ "$n_num" != "$latest_num" ]; then
      echo "FAIL $f claims current schema version $n, newest migration is $latest_mig" >&2
      fail=1
    fi
  done < <(grep -oiE 'current[^0-9]*schema version [0-9]+' "$f" \
    | grep -oE '[0-9]+$' || true)
done

# ---- 2. Metrics ------------------------------------------------------------
# Names registered/used as metrics in non-test Go code. `hubsync_console` is
# the console session cookie name, not a Prometheus metric.
code_metrics=$(grep -rhoE --include='*.go' --exclude='*_test.go' \
  'hubsync_[a-z0-9_]+' internal cmd | sort -u | grep -vx 'hubsync_console' || true)
doc_metrics=$(grep -rhoE --include='*.md' --exclude-dir=.git \
  'hubsync_[a-z0-9_]+' "${docs[@]}" | sort -u | grep -vx 'hubsync_console' || true)

while IFS= read -r m; do
  [ -n "$m" ] || continue
  if ! printf '%s\n' "$code_metrics" | grep -qx -- "$m"; then
    echo "FAIL docs mention unknown metric name: $m" >&2
    fail=1
  fi
done <<<"$doc_metrics"

# Every Prometheus descriptor in internal/metrics is expected to be documented.
while IFS= read -r m; do
  [ -n "$m" ] || continue
  if ! printf '%s\n' "$doc_metrics" | grep -qx -- "$m"; then
    echo "FAIL internal/metrics metric is undocumented: $m" >&2
    fail=1
  fi
done < <(grep -oE '"hubsync_[a-z0-9_]+"' internal/metrics/collector.go \
  | tr -d '"' | sort -u)

# ---- 3. CLI flags ----------------------------------------------------------
cli_flags=$(grep -oE -- '--[a-z][a-z0-9-]+' docs/cli.md | sort -u)
flag_count=0
for f in "${docs[@]}"; do
  commands=$(
    # Inline code spans that start with a hubsync command.
    grep -oE '`hubsync [^`]+`' "$f" 2>/dev/null | sed 's/^`//; s/`$//' || true
    # Command lines inside fenced code blocks (optionally shell-prompted).
    awk '
      /^[[:space:]]*```/ { in_block = !in_block; next }
      in_block {
        line = $0
        sub(/^[[:space:]]+/, "", line)
        sub(/^\$[[:space:]]+/, "", line)
        if (line ~ /^hubsync[[:space:]]/) print line
      }
    ' "$f"
  )
  while IFS= read -r flag; do
    [ -n "$flag" ] || continue
    g=$(printf '%s\n' "${commands:-}" | grep -nE -- "(^|[[:space:]])${flag}([[:space:]]|=|$)" | head -1 || true)
    [ -n "$g" ] || continue
    flag_count=$((flag_count + 1))
    if ! printf '%s\n' "$cli_flags" | grep -qx -- "$flag"; then
      echo "FAIL $f uses hubsync flag not in docs/cli.md: $flag" >&2
      fail=1
    fi
  done < <(printf '%s\n' "${commands:-}" | grep -oE -- '--[a-z][a-z0-9-]+' | sort -u | while read -r fl; do
      printf '%s\n' "$commands" | grep -qE -- "(^|[[:space:]])${fl}([[:space:]]|=|$)" && printf '%s\n' "$fl"
    done)
done

if [ "$fail" -ne 0 ]; then
  exit 1
fi
echo "docs-freshness-check: ${#mig_files[@]} migrations (latest $latest_mig), $(printf '%s\n' "$doc_metrics" | grep -c . || true) documented metrics, ${flag_count} CLI flag uses OK"
