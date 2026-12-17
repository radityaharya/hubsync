#!/usr/bin/env bash
# Starts the demo fleet plus one CRUD app per node and stays in the
# foreground; Ctrl-C (or killing this script) stops the apps, and
# `make demo-down` stops the fleet.
#
#   scripts/demo-up.sh            # default ports
#   PPROF=1 scripts/demo-up.sh    # also expose pprof: hub 6060, agent N 6060+N, apps 6081-6084
#
# Apps: hub http://127.0.0.1:18700, store-1 :18701, store-2 :18702, store-6 :18703
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
export PG_PORT="${PG_PORT:-56271}" HUB_PORT="${HUB_PORT:-18543}" ADMIN_PORT="${ADMIN_PORT:-19190}"
DEMO_DIR=/tmp/hubsync/demo
mkdir -p "$DEMO_DIR/logs"

if [ "${PPROF:-0}" = 1 ]; then export PPROF_PORT=6060; fi
scripts/demo-fleet.sh start

# The fleet starts the background traffic generator; the CRUD apps have their
# own simulator, so stop it and let the apps be the only writers.
if [ -f "$DEMO_DIR/pids/traffic.pid" ]; then
  kill "$(cat "$DEMO_DIR/pids/traffic.pid")" 2>/dev/null || true
  rm -f "$DEMO_DIR/pids/traffic.pid"
fi

go build -o "$DEMO_DIR/crud" ./demo/crud
pids=()
i=1
for spec in hub:demo_hub:18700 store-1:demo_store_1:18701 store-2:demo_store_2:18702 store-6:demo_store_6:18703; do
  IFS=: read -r node db port <<< "$spec"
  addr=""
  if [ "${PPROF:-0}" = 1 ]; then addr="127.0.0.1:608$i"; fi
  PPROF_ADDR="$addr" "$DEMO_DIR/crud" -node "$node" \
    -dsn "postgres://postgres:postgres@127.0.0.1:${PG_PORT}/${db}?sslmode=disable" \
    -addr "127.0.0.1:$port" > "$DEMO_DIR/logs/crud-$node.log" 2>&1 &
  pids+=("$!")
  i=$((i + 1))
done
trap 'kill "${pids[@]}" 2>/dev/null' EXIT INT TERM

cat <<EOF

Demo apps (one per node, each on its own database):
  hub      http://127.0.0.1:18700
  store-1  http://127.0.0.1:18701
  store-2  http://127.0.0.1:18702
  store-6  http://127.0.0.1:18703
Console:   http://127.0.0.1:${ADMIN_PORT}/console/
$(grep -h "initial login" "$DEMO_DIR/logs/hub.log" 2>/dev/null || true)
Ctrl-C stops the apps; make demo-down stops the fleet.
EOF
wait
