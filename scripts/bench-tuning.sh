#!/usr/bin/env bash
# Measure the hub apply benchmark under PostgreSQL -c setting variants.
# Each variant runs in a fresh throwaway Postgres container on HS_TUNE_PORT
# (default 55817) with the shared-test baseline flags plus the variant flags.
# The apply benchmark runs with 16 spokes x HS_TUNE_ROWS rows so all 16 apply
# workers are busy without 429 channel_busy retry gaps, isolating apply speed.
#
# Env: HS_TUNE_PORT (default 55817), HS_TUNE_SPOKES (default 16),
#      HS_TUNE_ROWS (default 30000), KEEP=1 leaves the last container running.
set -euo pipefail
cd "$(dirname "$0")/.."

port="${HS_TUNE_PORT:-55817}"
spokes="${HS_TUNE_SPOKES:-16}"
rows="${HS_TUNE_ROWS:-30000}"
version="${HS_PG_VERSION:-18}"
name="hubsync-bench-tune-${port}"
dsn="postgres://postgres:postgres@127.0.0.1:${port}/postgres?sslmode=disable"

down() {
  if [ "${KEEP:-}" != 1 ]; then
    docker rm -f -v "$name" >/dev/null 2>&1 || true
  fi
}
trap down EXIT

wait_ready() {
  local deadline=$((SECONDS + 60))
  until docker exec "$name" pg_isready -h 127.0.0.1 -p 5432 -U postgres -d postgres >/dev/null 2>&1; do
    if [ "$SECONDS" -ge "$deadline" ]; then
      echo "bench-tuning: postgres not ready after 60s" >&2
      exit 1
    fi
    sleep 0.2
  done
}

run_variant() {
  local label="$1"
  local flags="$2"
  echo "bench-tuning: variant ${label} flags=[${flags}]" >&2
  docker rm -f -v "$name" >/dev/null 2>&1 || true
  # shellcheck disable=SC2086
  docker run -d --name "$name" \
    -p "127.0.0.1:${port}:5432" \
    -e POSTGRES_USER=postgres \
    -e POSTGRES_PASSWORD=postgres \
    -e POSTGRES_DB=postgres \
    "postgres:${version}-alpine" \
    -c fsync=off \
    -c synchronous_commit=off \
    -c full_page_writes=off \
    -c max_connections=500 \
    $flags >/dev/null
  wait_ready
  local log
  log="$(mktemp "${TMPDIR:-/tmp}/hubsync-tune-${label}.XXXXXX.log")"
  if ! HS_PG_DSN="$dsn" HS_BENCH_FULL=0 HS_BENCH_SPOKES="$spokes" \
      HS_BENCH_STOCKTAKE_ROWS="$rows" \
      go test -count=1 -v -timeout 2h -tags 'integration bench' -run '^$' \
        -bench '^BenchmarkHubApply_16Workers_100Spokes$' -benchtime=1x \
        ./test/bench/ >"$log" 2>&1; then
    cat "$log" >&2
    rm -f "$log"
    echo "bench-tuning: variant ${label} failed" >&2
    exit 1
  fi
  local summary
  summary="$(grep 'HUB_APPLY ' "$log" | tail -1 || true)"
  rm -f "$log"
  if [ -z "$summary" ]; then
    echo "bench-tuning: variant ${label} produced no HUB_APPLY summary" >&2
    exit 1
  fi
  printf 'VARIANT\t%s\tflags=%s\t%s\n' "$label" "$flags" "$summary"
}

run_variant "baseline_sb256" "-c shared_buffers=256MB"
run_variant "sync_on_sb256" "-c shared_buffers=256MB -c synchronous_commit=on"
run_variant "sb128" "-c shared_buffers=128MB"
run_variant "sb1g" "-c shared_buffers=1GB"
run_variant "wal16g_sb256" "-c shared_buffers=256MB -c max_wal_size=16GB"
run_variant "work_mem64_sb256" "-c shared_buffers=256MB -c work_mem=64MB"
