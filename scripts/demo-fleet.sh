#!/usr/bin/env bash
# One-command demo fleet: real hub process, N real agent processes, one
# throwaway Postgres container hosting a hub database and one database per
# spoke, generated traffic and deliberately seeded console conditions.
#
# Usage:
#   scripts/demo-fleet.sh [start]   start the fleet (make demo)
#   scripts/demo-fleet.sh --check   verify the running fleet (make demo-check)
#   scripts/demo-fleet.sh --down    stop processes and remove the container
#
# Environment (all optional):
#   SPOKES=6 PG_PORT=56171 HUB_PORT=18443 ADMIN_PORT=19090
#   PG_VERSION=18 TRAFFIC_INTERVAL=1 DEMO_DIR=/tmp/hubsync/demo
#
# Only local loopback listeners are used and the binary, configs, tokens,
# logs and pidfiles live under /tmp/hubsync/demo, never in the repository.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

DEMO_DIR="${DEMO_DIR:-/tmp/hubsync/demo}"
BIN="$DEMO_DIR/hubsync"
STATE_FILE="$DEMO_DIR/state.env"
PID_DIR="$DEMO_DIR/pids"
CONFIG_DIR="$DEMO_DIR/config"
SECRET_DIR="$DEMO_DIR/secrets"
LOG_DIR="$DEMO_DIR/logs"

SPOKES="${SPOKES:-6}"
PG_PORT="${PG_PORT:-56171}"
HUB_PORT="${HUB_PORT:-18443}"
ADMIN_PORT="${ADMIN_PORT:-19090}"
PG_VERSION="${PG_VERSION:-18}"
TRAFFIC_INTERVAL="${TRAFFIC_INTERVAL:-1}"

CONTAINER="hubsync-demo-pg-${PG_PORT}"
HUB_DB="demo_hub"

# Filled in by start and saved in state.env.
PAUSED_NODE=""
FAILING_NODE=""
STOPPED_NODE=""
CONFLICT_A=""
CONFLICT_B=""
POISON_SKU="POISON-DEMO"
DEMO_CUSTOMER_ID="01940000-0000-7000-8000-00000000c001"

say() { printf 'demo-fleet: %s\n' "$*"; }
die() { printf 'demo-fleet: error: %s\n' "$*" >&2; exit 1; }

usage() {
  sed -n '2,17p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

load_state() {
  if [ -f "$STATE_FILE" ]; then
    # The file is written by this script and contains only shell assignments.
    # shellcheck disable=SC1090
    . "$STATE_FILE"
  fi
}

node_db() {
  local node="$1"
  if [ "$node" = "hub" ]; then
    printf '%s\n' "$HUB_DB"
  else
    printf 'demo_%s\n' "${node//-/_}"
  fi
}

zone_for_index() {
  case $(( ($1 - 1) % 3 )) in
    0) printf 'zone-a\n' ;;
    1) printf 'zone-b\n' ;;
    *) printf 'zone-c\n' ;;
  esac
}

port_in_use() {
  local port="$1"
  timeout 1 bash -c "exec 3<>/dev/tcp/127.0.0.1/${port}" >/dev/null 2>&1
}

http_code() {
  local url="$1"
  curl -sS --max-time 5 -o /dev/null -w '%{http_code}' "$url" 2>/dev/null || true
}

psql_q() {
  local db="$1" sql="$2"
  docker exec -i "$CONTAINER" psql -v ON_ERROR_STOP=1 -U postgres -d "$db" -qAtc "$sql"
}

psql_file() {
  local db="$1" file="$2"
  docker exec -i "$CONTAINER" psql -v ON_ERROR_STOP=1 -U postgres -d "$db" -q < "$file"
}

wait_for_sql_eq() {
  local db="$1" sql="$2" want="$3" timeout="$4" desc="$5"
  local deadline=$((SECONDS + timeout)) got=""
  while :; do
    got=$(psql_q "$db" "$sql" 2>/dev/null || true)
    if [ "$got" = "$want" ]; then
      return 0
    fi
    if [ "$SECONDS" -ge "$deadline" ]; then
      printf 'demo-fleet: timeout waiting for %s (got "%s", want "%s")\n' "$desc" "$got" "$want" >&2
      return 1
    fi
    sleep 0.5
  done
}

wait_for_sql_ge() {
  local db="$1" sql="$2" want="$3" timeout="$4" desc="$5"
  local deadline=$((SECONDS + timeout)) got=""
  while :; do
    got=$(psql_q "$db" "$sql" 2>/dev/null || true)
    case "$got" in
      ''|*[!0-9]*) ;;
      *)
        if [ "$got" -ge "$want" ]; then
          return 0
        fi
        ;;
    esac
    if [ "$SECONDS" -ge "$deadline" ]; then
      printf 'demo-fleet: timeout waiting for %s (got "%s", want >= %s)\n' "$desc" "$got" "$want" >&2
      return 1
    fi
    sleep 0.5
  done
}

wait_for_http() {
  local url="$1" want="$2" timeout="$3" desc="$4"
  local deadline=$((SECONDS + timeout)) code=""
  while :; do
    code=$(http_code "$url")
    if [ "$code" = "$want" ]; then
      return 0
    fi
    if [ "$SECONDS" -ge "$deadline" ]; then
      printf 'demo-fleet: timeout waiting for %s (%s answered "%s", want %s)\n' "$desc" "$url" "$code" "$want" >&2
      return 1
    fi
    sleep 0.5
  done
}

pid_alive() {
  local pid="$1"
  [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null
}

agent_pid_alive() {
  local node="$1"
  local pf="$PID_DIR/agent-$node.pid"
  local pid=""
  [ -f "$pf" ] || return 1
  pid=$(tr -d '[:space:]' < "$pf" || true)
  pid_alive "$pid"
}

write_hub_config() {
  cat > "$CONFIG_DIR/hub.yaml" <<EOF
node_id: hub
role: hub
database_url: postgres://postgres:postgres@127.0.0.1:${PG_PORT}/${HUB_DB}?sslmode=disable
log: { level: info, format: json }
compression: zstd
hub:
  listen: 127.0.0.1:${HUB_PORT}
  admin_listen: 127.0.0.1:${ADMIN_PORT}
  insecure_plaintext: true
  apply_workers: 16
  channel_backlog_limit: 2000000
  max_outbox_age: 168h
  max_concurrent_loads: 2
  on_row_error: block
  console:
    enabled: true
    environment: demo
    lag_target: 30s
    public_url: http://127.0.0.1:${HUB_PORT}
EOF
}

write_spoke_config() {
  local node="$1"
  local db
  db="$(node_db "$node")"
  cat > "$CONFIG_DIR/$node.yaml" <<EOF
node_id: ${node}
role: agent
database_url: postgres://postgres:postgres@127.0.0.1:${PG_PORT}/${db}?sslmode=disable
log: { level: info, format: json }
compression: zstd
agent:
  hub_url: http://127.0.0.1:${HUB_PORT}
  token_file: ${SECRET_DIR}/${node}.token
  insecure_plaintext: true
  admin_listen: 127.0.0.1:0
  poll_interval: 2s
  max_parallel_channels: 2
  max_attempts: 10
EOF
}

write_state() {
  cat > "$STATE_FILE" <<EOF
SPOKES=${SPOKES}
PG_PORT=${PG_PORT}
HUB_PORT=${HUB_PORT}
ADMIN_PORT=${ADMIN_PORT}
CONTAINER=${CONTAINER}
HUB_DB=${HUB_DB}
PAUSED_NODE=${PAUSED_NODE}
FAILING_NODE=${FAILING_NODE}
STOPPED_NODE=${STOPPED_NODE}
CONFLICT_A=${CONFLICT_A}
CONFLICT_B=${CONFLICT_B}
POISON_SKU=${POISON_SKU}
DEMO_CUSTOMER_ID=${DEMO_CUSTOMER_ID}
EOF
}

run_setup() {
  if ! "$@" >> "$LOG_DIR/setup.log" 2>&1; then
    printf 'demo-fleet: setup command failed: %s\n' "$*" >&2
    tail -n 30 "$LOG_DIR/setup.log" >&2 || true
    return 1
  fi
}

do_down() {
  local container="${CONTAINER:-hubsync-demo-pg-${PG_PORT:-56171}}"
  local pidfile pid cmd i
  if [ -d "$PID_DIR" ]; then
    for pidfile in "$PID_DIR"/*.pid; do
      [ -e "$pidfile" ] || continue
      pid=$(tr -d '[:space:]' < "$pidfile" || true)
      if pid_alive "$pid"; then
        cmd=$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)
        case "$cmd" in
          *"$DEMO_DIR/hubsync"*|*"scripts/demo/traffic.sh"*)
            kill -TERM "$pid" 2>/dev/null || true
            for i in {1..50}; do
              pid_alive "$pid" || break
              sleep 0.1
            done
            if pid_alive "$pid"; then
              kill -KILL "$pid" 2>/dev/null || true
            fi
            say "stopped ${pidfile##*/} (pid $pid)"
            ;;
          *)
            say "not killing pid $pid from ${pidfile##*/}: command line is not a demo process"
            ;;
        esac
      fi
      rm -f "$pidfile"
    done
  fi
  rm -rf "$PID_DIR" "$CONFIG_DIR" "$SECRET_DIR"
  if docker inspect "$container" >/dev/null 2>&1; then
    docker rm -f "$container" >/dev/null 2>&1 || true
    say "removed container $container (its hub and spoke databases are gone with it)"
  else
    say "no container $container to remove"
  fi
  rm -f "$STATE_FILE"
  say "stopped; logs kept in $LOG_DIR"
}

cleanup_on_error() {
  local rc=$?
  trap - EXIT
  if [ "$rc" -eq 0 ]; then
    exit 0
  fi
  printf 'demo-fleet: start failed (exit %d); cleaning up started processes and container\n' "$rc" >&2
  do_down >&2 || true
  exit "$rc"
}

stop_agent_process() {
  local node="$1"
  local pf="$PID_DIR/agent-$node.pid"
  local pid="" i
  [ -f "$pf" ] || die "no pidfile for agent $node at $pf"
  pid=$(tr -d '[:space:]' < "$pf" || true)
  if pid_alive "$pid"; then
    kill -TERM "$pid" 2>/dev/null || true
    for i in {1..100}; do
      pid_alive "$pid" || break
      sleep 0.1
    done
    if pid_alive "$pid"; then
      kill -KILL "$pid" 2>/dev/null || true
    fi
  fi
  rm -f "$pf"
  if [ -n "$pid" ] && pid_alive "$pid"; then
    die "could not stop agent pid $pid for $node"
  fi
}

start_web_build_if_needed() {
  if [ -f "$ROOT/internal/console/webui/dist/index.html" ]; then
    say "web console already built (internal/console/webui/dist)"
    return 0
  fi
  if [ ! -d "$ROOT/web/node_modules" ] || [ ! -f "$ROOT/web/dist/index.html" ]; then
    if ! command -v node >/dev/null 2>&1 || ! command -v npm >/dev/null 2>&1; then
      say "note: node/npm not found; skipping web console build (console will serve the built-in 'not built' page)"
      return 0
    fi
    say "building web console with scripts/build-web.sh (can take a few minutes)"
    mkdir -p "$DEMO_DIR"
    if ! "$ROOT/scripts/build-web.sh" > "$DEMO_DIR/web-build.log" 2>&1; then
      printf 'demo-fleet: web build failed; see %s\n' "$DEMO_DIR/web-build.log" >&2
      tail -n 20 "$DEMO_DIR/web-build.log" >&2 || true
      return 1
    fi
    say "web console build finished"
    return 0
  fi
  # web/node_modules and web/dist exist but the embedded copy was cleaned:
  # rebuild to copy dist into internal/console/webui/dist.
  if ! command -v node >/dev/null 2>&1 || ! command -v npm >/dev/null 2>&1; then
    say "note: node/npm not found; skipping web console build (console will serve the built-in 'not built' page)"
    return 0
  fi
  say "copying web console build with scripts/build-web.sh"
  mkdir -p "$DEMO_DIR"
  if ! "$ROOT/scripts/build-web.sh" > "$DEMO_DIR/web-build.log" 2>&1; then
    printf 'demo-fleet: web build failed; see %s\n' "$DEMO_DIR/web-build.log" >&2
    tail -n 20 "$DEMO_DIR/web-build.log" >&2 || true
    return 1
  fi
  return 0
}

cmd_start() {
  local node i zone token
  local console_line console_user console_pass spoke_args=()

  # ---- preflight ---------------------------------------------------------
  if [ -e "$STATE_FILE" ] || compgen -G "$PID_DIR/*.pid" >/dev/null 2>&1 \
      || docker inspect "$CONTAINER" >/dev/null 2>&1; then
    die "demo fleet is already running or was not cleaned up (state under $DEMO_DIR); run 'make demo-down' first"
  fi
  case "$SPOKES" in
    ''|*[!0-9]*) die "SPOKES must be an integer (got '$SPOKES')" ;;
  esac
  if [ "$SPOKES" -lt 5 ]; then
    die "SPOKES must be at least 5 (a conflict pair plus paused, failing and disconnected spokes)"
  fi
  if [ "$SPOKES" -gt 50 ]; then
    die "SPOKES must be 50 or fewer (got $SPOKES)"
  fi
  for pair in "PG_PORT:$PG_PORT" "HUB_PORT:$HUB_PORT" "ADMIN_PORT:$ADMIN_PORT"; do
    name="${pair%%:*}"
    port="${pair#*:}"
    case "$port" in
      ''|*[!0-9]*) die "$name must be a TCP port number (got '$port')" ;;
    esac
    if [ "$port" -lt 1 ] || [ "$port" -gt 65535 ]; then
      die "$name is out of range (got $port)"
    fi
  done
  if [ "$PG_PORT" = "$HUB_PORT" ] || [ "$PG_PORT" = "$ADMIN_PORT" ] || [ "$HUB_PORT" = "$ADMIN_PORT" ]; then
    die "PG_PORT, HUB_PORT and ADMIN_PORT must be distinct (got $PG_PORT, $HUB_PORT, $ADMIN_PORT)"
  fi
  command -v docker >/dev/null 2>&1 || die "docker is required"
  docker info >/dev/null 2>&1 || die "docker daemon is not available"
  command -v go >/dev/null 2>&1 || die "go is required to build $BIN"
  command -v curl >/dev/null 2>&1 || die "curl is required for health checks"
  for pair in "PG_PORT:$PG_PORT" "HUB_PORT:$HUB_PORT" "ADMIN_PORT:$ADMIN_PORT"; do
    name="${pair%%:*}"
    port="${pair#*:}"
    if port_in_use "$port"; then
      die "port $port ($name) is already in use; choose another PG_PORT/HUB_PORT/ADMIN_PORT or stop the other process"
    fi
  done

  # Deliberately seeded roles: two healthy spokes for the LWW conflict and the
  # propagation check, then one failing, one disconnected and one paused.
  CONFLICT_A="store-1"
  CONFLICT_B="store-2"
  FAILING_NODE="store-3"
  STOPPED_NODE="store-4"
  PAUSED_NODE="store-5"

  # ---- build web console and binary under /tmp/hubsync/demo -------------
  mkdir -p "$DEMO_DIR" "$LOG_DIR"
  start_web_build_if_needed
  say "building $BIN from ./cmd/hubsync"
  if ! (cd "$ROOT" && CGO_ENABLED=0 go build -trimpath -o "$BIN" ./cmd/hubsync) > "$LOG_DIR/build.log" 2>&1; then
    printf 'demo-fleet: go build failed; see %s\n' "$LOG_DIR/build.log" >&2
    tail -n 20 "$LOG_DIR/build.log" >&2 || true
    exit 1
  fi

  mkdir -p "$PID_DIR" "$CONFIG_DIR" "$SECRET_DIR" "$LOG_DIR"
  : > "$LOG_DIR/setup.log"
  write_state
  CONTAINER="hubsync-demo-pg-${PG_PORT}"
  trap cleanup_on_error EXIT

  # ---- Postgres container, databases and seed schemas --------------------
  local deadline
  say "starting Postgres container $CONTAINER on 127.0.0.1:${PG_PORT} (postgres:${PG_VERSION}-alpine)"
  docker run -d --name "$CONTAINER" \
    -p "127.0.0.1:${PG_PORT}:5432" \
    -e POSTGRES_USER=postgres \
    -e POSTGRES_PASSWORD=postgres \
    -e POSTGRES_DB=postgres \
    "postgres:${PG_VERSION}-alpine" \
    -c fsync=off \
    -c synchronous_commit=off \
    -c full_page_writes=off \
    -c max_connections=500 \
    -c shared_buffers=256MB \
    -c shared_preload_libraries=pg_stat_statements >/dev/null
  deadline=$((SECONDS + 60))
  until docker exec "$CONTAINER" pg_isready -h 127.0.0.1 -p 5432 -U postgres -d postgres >/dev/null 2>&1; do
    if [ "$SECONDS" -ge "$deadline" ]; then
      die "Postgres container did not become ready within 60s"
    fi
    sleep 0.2
  done

  say "creating hub database $HUB_DB and $SPOKES spoke databases"
  psql_q postgres "CREATE DATABASE ${HUB_DB}" >/dev/null
  # The console's "slowest statements" panel reads it on the hub database.
  psql_q "$HUB_DB" "CREATE EXTENSION IF NOT EXISTS pg_stat_statements" >/dev/null
  for i in $(seq 1 "$SPOKES"); do
    psql_q postgres "CREATE DATABASE $(node_db "store-$i")" >/dev/null
  done
  psql_file "$HUB_DB" "$ROOT/deploy/seed/schema_hub.sql"
  for i in $(seq 1 "$SPOKES"); do
    psql_file "$(node_db "store-$i")" "$ROOT/deploy/seed/schema_store.sql"
  done

  # ---- configs, init, node registration, sync config --------------------
  write_hub_config
  run_setup "$BIN" admin init --config "$CONFIG_DIR/hub.yaml"
  say "registering $SPOKES spokes on the hub"
  for i in $(seq 1 "$SPOKES"); do
    node="store-$i"
    if ! token="$("$BIN" admin node register --node "$node" --group store --config "$CONFIG_DIR/hub.yaml" 2>>"$LOG_DIR/setup.log")"; then
      printf 'demo-fleet: register node %s failed\n' "$node" >&2
      tail -n 30 "$LOG_DIR/setup.log" >&2 || true
      exit 1
    fi
    token="$(printf '%s' "$token" | tr -d '[:space:]')"
    [ -n "$token" ] || die "admin node register returned an empty token for $node"
    ( umask 077; printf '%s\n' "$token" > "$SECRET_DIR/$node.token" )
    chmod 400 "$SECRET_DIR/$node.token"
    write_spoke_config "$node"
    run_setup "$BIN" admin init --config "$CONFIG_DIR/$node.yaml"
    zone="$(zone_for_index "$i")"
    psql_q "$HUB_DB" "INSERT INTO hs_meta (key, value) VALUES ('node_meta:$node', '{\"zone\":\"$zone\",\"tags\":[\"demo\"]}') ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value" >/dev/null
  done

  say "applying deploy/sync.yaml on the hub and installing hub capture"
  run_setup "$BIN" admin apply --file "$ROOT/deploy/sync.yaml" --confirm --config "$CONFIG_DIR/hub.yaml"
  run_setup "$BIN" admin capture install --all --config "$CONFIG_DIR/hub.yaml"

  # ---- hub process and first-run console credentials ---------------------
  say "starting hub on 127.0.0.1:${HUB_PORT} (admin/console 127.0.0.1:${ADMIN_PORT})"
  # PPROF_PORT (optional): hub profiling on that port, agent N on PPROF_PORT+N.
  PPROF_ADDR="${PPROF_PORT:+127.0.0.1:${PPROF_PORT}}" \
    nohup "$BIN" hub --config "$CONFIG_DIR/hub.yaml" > "$LOG_DIR/hub.log" 2>&1 < /dev/null &
  echo "$!" > "$PID_DIR/hub.pid"
  wait_for_http "http://127.0.0.1:${ADMIN_PORT}/readyz" 200 60 "hub /readyz"
  console_line=""
  deadline=$((SECONDS + 30))
  while [ "$SECONDS" -lt "$deadline" ]; do
    console_line=$(grep -m1 'hubsync console: initial login' "$LOG_DIR/hub.log" || true)
    [ -n "$console_line" ] && break
    sleep 0.2
  done
  if [ -z "$console_line" ]; then
    tail -n 20 "$LOG_DIR/hub.log" >&2 || true
    die "hub log has no 'hubsync console: initial login' line"
  fi
  read -r console_user console_pass < <(awk '{
    for (i = 1; i <= NF; i++) {
      if ($i == "login") { print $(i + 1), $(i + 3); exit }
    }
  }' <<<"$console_line")

  # ---- agents: first /hello does the snapshot load and capture install ----
  say "starting $SPOKES agents (first hello configures capture and loads the snapshot)"
  for i in $(seq 1 "$SPOKES"); do
    node="store-$i"
    PPROF_ADDR="${PPROF_PORT:+127.0.0.1:$((PPROF_PORT + i))}" \
      nohup "$BIN" agent --config "$CONFIG_DIR/$node.yaml" > "$LOG_DIR/agent-$node.log" 2>&1 < /dev/null &
    echo "$!" > "$PID_DIR/agent-$node.pid"
    spoke_args+=("$node:$(node_db "$node")")
  done
  for i in $(seq 1 "$SPOKES"); do
    node="store-$i"
    wait_for_sql_eq "$HUB_DB" "SELECT status FROM hs_node WHERE node_id = '$node'" "active" 120 "node $node active after initial load"
  done

  say "installing and verifying capture on each spoke database"
  for i in $(seq 1 "$SPOKES"); do
    node="store-$i"
    run_setup "$BIN" admin capture install --all --config "$CONFIG_DIR/$node.yaml"
    run_setup "$BIN" admin capture verify --config "$CONFIG_DIR/$node.yaml"
  done

  # ---- deliberately seeded conditions ------------------------------------
  say "seeding an LWW conflict between $CONFLICT_A and $CONFLICT_B"
  psql_q "$HUB_DB" "INSERT INTO public.customer (customer_id, name, phone, email, updated_at, updated_by)
                    VALUES ('${DEMO_CUSTOMER_ID}', 'Demo Customer', NULL, NULL, now(), 'hub')" >/dev/null
  for node in "$CONFLICT_A" "$CONFLICT_B"; do
    wait_for_sql_eq "$(node_db "$node")" \
      "SELECT count(*) FROM public.customer WHERE customer_id = '${DEMO_CUSTOMER_ID}'" "1" 30 \
      "seed customer replicated to $node"
  done
  psql_q "$(node_db "$CONFLICT_A")" \
    "UPDATE public.customer SET name = 'Demo Customer (${CONFLICT_A} edit)' WHERE customer_id = '${DEMO_CUSTOMER_ID}'" >/dev/null
  psql_q "$(node_db "$CONFLICT_B")" \
    "UPDATE public.customer SET name = 'Demo Customer (${CONFLICT_B} edit)' WHERE customer_id = '${DEMO_CUSTOMER_ID}'" >/dev/null
  wait_for_sql_ge "$HUB_DB" \
    "SELECT count(*) FROM hs_conflict_log WHERE pk->>'customer_id' = '${DEMO_CUSTOMER_ID}'" 1 30 \
    "LWW conflict recorded in hub hs_conflict_log"

  say "seeding an artificially failing change for $FAILING_NODE (poison product ${POISON_SKU})"
  psql_q "$(node_db "$FAILING_NODE")" \
    "ALTER TABLE public.product ADD CONSTRAINT demo_poison_reject CHECK (sku NOT LIKE 'POISON-%')" >/dev/null
  psql_q "$HUB_DB" \
    "INSERT INTO public.product (product_id, sku, name)
     VALUES ('01940000-0000-7000-8000-00000000f001', '${POISON_SKU}', 'Poison demo row (rejected by ${FAILING_NODE})')" >/dev/null
  wait_for_sql_ge "$HUB_DB" \
    "SELECT count(*) FROM hs_batch WHERE peer = '${FAILING_NODE}' AND channel = 'catalog' AND status = 'failed'" 1 90 \
    "failed catalog batch for ${FAILING_NODE}"

  say "pausing $PAUSED_NODE (hs_node.status = disabled, same as console Pause sync)"
  psql_q "$HUB_DB" "UPDATE hs_node SET status = 'disabled' WHERE node_id = '${PAUSED_NODE}'" >/dev/null

  say "stopping the agent for $STOPPED_NODE (disconnected state)"
  stop_agent_process "$STOPPED_NODE"

  # ---- traffic generator --------------------------------------------------
  say "starting traffic generator (hub catalog and rotating spoke sales every ${TRAFFIC_INTERVAL}s)"
  nohup "$ROOT/scripts/demo/traffic.sh" "$CONTAINER" "$HUB_DB" "$TRAFFIC_INTERVAL" "${spoke_args[@]}" \
    > "$LOG_DIR/traffic.log" 2>&1 < /dev/null &
  echo "$!" > "$PID_DIR/traffic.pid"

  # ---- summary ------------------------------------------------------------
  printf '\nHubsync demo fleet is running.\n'
  printf '  Console URL     : http://127.0.0.1:%s/console/\n' "$ADMIN_PORT"
  printf '  Initial login   : %s / %s  (from %s/hub.log; change it on first login)\n' \
    "$console_user" "$console_pass" "$LOG_DIR"
  printf '  Hub public URL  : http://127.0.0.1:%s\n' "$HUB_PORT"
  printf '  Log dir         : %s\n' "$LOG_DIR"
  printf '  PIDs            : hub=%s traffic=%s\n' "$(cat "$PID_DIR/hub.pid")" "$(cat "$PID_DIR/traffic.pid")"
  for i in $(seq 1 "$SPOKES"); do
    node="store-$i"
    if [ -f "$PID_DIR/agent-$node.pid" ]; then
      printf '                    agent-%s=%s\n' "$node" "$(cat "$PID_DIR/agent-$node.pid")"
    else
      printf '                    agent-%s=stopped (disconnected demo spoke)\n' "$node"
    fi
  done
  printf '  Seeded states   : paused=%s (disabled), failing=%s (poison product %s), disconnected=%s (agent stopped), conflict=%s/%s (customer %s)\n' \
    "$PAUSED_NODE" "$FAILING_NODE" "$POISON_SKU" "$STOPPED_NODE" "$CONFLICT_A" "$CONFLICT_B" "$DEMO_CUSTOMER_ID"
  printf '  Self-check      : scripts/demo-fleet.sh --check\n'
  printf '  Stop            : make demo-down\n\n'
}

cmd_check() {
  local fails=0 node status age count stores id start deadline n seen elapsed
  local conflicts failed_batches alive

  if [ ! -f "$STATE_FILE" ]; then
    die "demo is not running (missing $STATE_FILE); start it with 'make demo'"
  fi
  load_state
  command -v curl >/dev/null 2>&1 || die "curl is required for checks"
  if [ "$(docker inspect -f '{{.State.Running}}' "$CONTAINER" 2>/dev/null || true)" != "true" ]; then
    die "demo Postgres container $CONTAINER is not running"
  fi
  [ -n "$SPOKES" ] || SPOKES=6

  pass() { printf 'PASS %s\n' "$*"; }
  fail() { printf 'FAIL %s\n' "$*"; fails=$((fails + 1)); }

  local code
  code=$(http_code "http://127.0.0.1:${ADMIN_PORT}/readyz")
  if [ "$code" = "200" ]; then pass "hub /readyz -> 200"; else fail "hub /readyz -> '$code' (want 200)"; fi

  code=$(http_code "http://127.0.0.1:${ADMIN_PORT}/console/")
  if [ "$code" = "200" ]; then pass "console /console/ -> 200"; else fail "console /console/ -> '$code' (want 200)"; fi

  count=$(psql_q "$HUB_DB" "SELECT count(*) FROM hs_node" 2>/dev/null || echo 0)
  stores=$(psql_q "$HUB_DB" "SELECT count(*) FROM hs_node WHERE node_group = 'store'" 2>/dev/null || echo 0)
  if [ "$count" = "$((SPOKES + 1))" ] && [ "$stores" = "$SPOKES" ]; then
    pass "hs_node has $count rows (1 hub + $SPOKES spokes)"
  else
    fail "hs_node rows=$count store=$stores (want $((SPOKES + 1)) and $SPOKES)"
  fi

  for i in $(seq 1 "$SPOKES"); do
    node="store-$i"
    status=$(psql_q "$HUB_DB" "SELECT status FROM hs_node WHERE node_id = '$node'" 2>/dev/null || true)
    age=$(psql_q "$HUB_DB" "SELECT coalesce(floor(extract(epoch FROM (now() - last_seen)))::bigint, -1) FROM hs_node WHERE node_id = '$node'" 2>/dev/null || true)
    case "$age" in ''|*[!0-9-]*) age=-1 ;; esac
    alive=0
    if agent_pid_alive "$node"; then alive=1; fi
    if [ "$node" = "$STOPPED_NODE" ]; then
      if [ "$alive" -eq 1 ]; then
        fail "$node agent is still running (want stopped/disconnected)"
      elif [ "$age" -lt 0 ]; then
        fail "$node has never reported last_seen"
      else
        pass "$node agent stopped; last_seen age ${age}s (disconnected state in console)"
      fi
    elif [ "$status" = "disabled" ] || [ "$node" = "$PAUSED_NODE" ]; then
      if [ "$status" != "disabled" ]; then
        fail "$node status is '$status' (want disabled for the paused demo spoke)"
      elif [ "$alive" -ne 1 ]; then
        fail "$node paused agent process is not running"
      elif [ "$age" -lt 0 ] || [ "$age" -gt 300 ]; then
        fail "$node last_seen age ${age}s (want recent, <=300s for paused agent)"
      else
        pass "$node paused (status disabled); last_seen age ${age}s (recent)"
      fi
    else
      if [ "$alive" -ne 1 ]; then
        fail "$node agent process is not running"
      elif [ "$age" -lt 0 ] || [ "$age" -gt 60 ]; then
        fail "$node last_seen age ${age}s (want recent, <60s)"
      else
        pass "$node last_seen age ${age}s (recent)"
      fi
    fi
  done

  # A row written on one spoke must appear on another: the shared customer
  # table relays store -> store through the hub (LWW route).
  local src="${CONFLICT_A:-store-1}" dst="${CONFLICT_B:-store-2}"
  start=$SECONDS
  id=$(psql_q "$(node_db "$src")" "INSERT INTO public.customer (customer_id, name, updated_at, updated_by)
                                   VALUES (gen_random_uuid(), 'check row ${start}', now(), 'check')
                                   RETURNING customer_id" 2>/dev/null || true)
  id="$(printf '%s' "$id" | tr -d '[:space:]')"
  if [ -z "$id" ]; then
    fail "could not write check row on $src"
  else
    deadline=$((SECONDS + 60))
    seen=0
    while :; do
      n=$(psql_q "$(node_db "$dst")" "SELECT count(*) FROM public.customer WHERE customer_id = '${id}'" 2>/dev/null || true)
      if [ "$n" = "1" ]; then
        seen=1
        break
      fi
      if [ "$SECONDS" -ge "$deadline" ]; then
        break
      fi
      sleep 0.5
    done
    elapsed=$((SECONDS - start))
    if [ "$seen" -eq 1 ]; then
      pass "row from $src appeared on $dst in ${elapsed}s (customer $id)"
    else
      fail "row from $src did not appear on $dst within 60s (customer $id)"
    fi
  fi

  conflicts=$(psql_q "$HUB_DB" "SELECT count(*) FROM hs_conflict_log" 2>/dev/null || echo 0)
  failed_batches=$(psql_q "$HUB_DB" "SELECT count(*) FROM hs_batch WHERE status = 'failed'" 2>/dev/null || echo 0)
  printf 'INFO seeded states: paused=%s disabled, failing=%s failed_batches=%s, disconnected=%s stopped, conflicts_logged=%s\n' \
    "$PAUSED_NODE" "$FAILING_NODE" "$failed_batches" "$STOPPED_NODE" "$conflicts"

  if [ "$fails" -ne 0 ]; then
    printf 'check FAILED (%d checks)\n' "$fails"
    exit 1
  fi
  printf 'check ok\n'
}

cmd_down() {
  load_state
  do_down
}

mode="${1:-start}"
case "$mode" in
  start) cmd_start ;;
  --check|check) cmd_check ;;
  down|--down) cmd_down ;;
  -h|--help) usage ;;
  *) usage >&2; exit 2 ;;
esac
