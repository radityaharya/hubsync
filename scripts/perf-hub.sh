#!/usr/bin/env bash
# Hub load measurement: starts a fresh demo fleet (no traffic generator), turns
# on pg_stat_statements on the hub database, drives a fixed write rate through
# the demo CRUD apps' simulators, then reports hub database statements per
# acked batch, hub database execution time, batches acked and hub CPU.
#
#   scripts/perf-hub.sh [label]      # writes /tmp/hubsync/perf/<label>.txt
#
# Env: RATE (writes/s per app, default 25), WARMUP (s, default 30),
#      WINDOW (s, default 60). Ports match scripts/demo-up.sh.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
label="${1:-run}"
RATE="${RATE:-25}" WARMUP="${WARMUP:-30}" WINDOW="${WINDOW:-60}"
export PG_PORT="${PG_PORT:-56271}" HUB_PORT="${HUB_PORT:-18543}" ADMIN_PORT="${ADMIN_PORT:-19190}"
DEMO_DIR=/tmp/hubsync/demo
OUT_DIR=/tmp/hubsync/perf
CONTAINER="hubsync-demo-pg-${PG_PORT}"
mkdir -p "$OUT_DIR"

q() { docker exec "$CONTAINER" psql -U postgres -d demo_hub -qAtc "$1"; }

scripts/demo-fleet.sh --down >/dev/null 2>&1 || true
docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
scripts/demo-fleet.sh start > "$OUT_DIR/$label.start.log" 2>&1
kill "$(cat "$DEMO_DIR/pids/traffic.pid")" 2>/dev/null || true

docker exec "$CONTAINER" psql -U postgres -qc "ALTER SYSTEM SET shared_preload_libraries = 'pg_stat_statements'" \
  -c "ALTER SYSTEM SET pg_stat_statements.track = 'all'" >/dev/null
docker restart "$CONTAINER" >/dev/null
for _ in $(seq 1 60); do q "select 1" >/dev/null 2>&1 && break; sleep 0.5; done
q "CREATE EXTENSION IF NOT EXISTS pg_stat_statements" >/dev/null

go build -o "$DEMO_DIR/crud" ./demo/crud
pids=()
for spec in hub:demo_hub:18700 store-1:demo_store_1:18701 store-2:demo_store_2:18702 store-6:demo_store_6:18703; do
  IFS=: read -r node db port <<< "$spec"
  "$DEMO_DIR/crud" -node "$node" -dsn "postgres://postgres:postgres@127.0.0.1:${PG_PORT}/${db}?sslmode=disable" \
    -addr "127.0.0.1:$port" > "$DEMO_DIR/logs/crud-$node.log" 2>&1 &
  pids+=("$!")
done
trap 'kill "${pids[@]}" 2>/dev/null || true' EXIT
sleep 2
for port in 18700 18701 18702 18703; do
  curl -s -m 3 -X POST -H 'Content-Type: application/json' -d "{\"rate\":${RATE}}" "http://127.0.0.1:$port/api/sim" >/dev/null
done
sleep "$WARMUP"

hub_pid=$(cat "$DEMO_DIR/pids/hub.pid")
cpu() { awk '{print $14+$15}' "/proc/$hub_pid/stat"; }
q "select pg_stat_statements_reset()" >/dev/null
a0=$(q "select count(*) from hs_batch where status='acked'")
r0=$(q "select coalesce(sum(row_count),0) from hs_batch where status='acked'")
p0=$(q "select coalesce(sum(calls),0) from pg_stat_statements s join pg_database d on d.oid=s.dbid where d.datname='demo_hub' and query like 'SELECT batch_id, peer, channel, from_no%'")
c0=$(cpu)
sleep "$WINDOW"
c1=$(cpu)
a1=$(q "select count(*) from hs_batch where status='acked'")
r1=$(q "select coalesce(sum(row_count),0) from hs_batch where status='acked'")
polls=$(q "select coalesce(sum(calls),0) from pg_stat_statements s join pg_database d on d.oid=s.dbid where d.datname='demo_hub' and query like 'SELECT batch_id, peer, channel, from_no%'")
backlog=$(q "select coalesce(sum(t.row_count),0) from hs_txn t join hs_cursor c on c.channel=t.channel join hs_node n on n.node_id=c.peer and n.status='active' where t.commit_no > c.acked_no")
read -r calls ms < <(q "select coalesce(sum(calls),0), round(coalesce(sum(total_exec_time),0)) from pg_stat_statements s join pg_database d on d.oid=s.dbid where d.datname='demo_hub' and query not ilike '%pg_stat_statements%'" | tr '|' ' ')
batches=$((a1 - a0))
tck=$(getconf CLK_TCK)
{
  echo "label=$label rate=${RATE}/s/app window=${WINDOW}s"
  echo "batches_acked=$batches"
  rows=$((r1 - r0))
  echo "rows_acked=$rows"
  echo "polls=$polls"
  echo "backlog_rows_at_end=$backlog"
  echo "statements_per_poll=$(awk -v c="$calls" -v p="$polls" 'BEGIN{printf "%.1f", (p>0)?c/p:0}')"
  echo "statements_per_1k_rows=$(awk -v c="$calls" -v r="$rows" 'BEGIN{printf "%.0f", (r>0)?c*1000/r:0}')"
  echo "db_exec_ms_per_1k_rows=$(awk -v m="$ms" -v r="$rows" 'BEGIN{printf "%.0f", (r>0)?m*1000/r:0}')"
  echo "hub_db_statements=$calls"
  echo "statements_per_batch=$(awk -v c="$calls" -v b="$batches" 'BEGIN{printf "%.1f", (b>0)?c/b:0}')"
  echo "hub_db_exec_ms=$ms"
  echo "hub_db_exec_ms_per_batch=$(awk -v m="$ms" -v b="$batches" 'BEGIN{printf "%.2f", (b>0)?m/b:0}')"
  echo "hub_cpu_cores=$(awk -v d="$((c1 - c0))" -v t="$tck" -v w="$WINDOW" 'BEGIN{printf "%.3f", d/t/w}')"
  echo "--- top statements by calls"
  q "select calls, round(total_exec_time::numeric,0), left(regexp_replace(query, '\s+', ' ', 'g'), 100) from pg_stat_statements s join pg_database d on d.oid=s.dbid where d.datname='demo_hub' order by calls desc limit 15"
} | tee "$OUT_DIR/$label.txt"
