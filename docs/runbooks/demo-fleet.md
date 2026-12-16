# Demo fleet

## Purpose

Start a complete local Hubsync fleet with one command: a throwaway PostgreSQL container with a hub database and one database per spoke, a real `hubsync hub` (plaintext on loopback, web console enabled), one real `hubsync agent` process per spoke, generated traffic and deliberately seeded conditions so every console state and page has real data. Everything runs from `/tmp/hubsync/demo`, never from the repository.

## Preconditions

- Docker daemon reachable and the `postgres:18-alpine` image available (override with `PG_VERSION`).
- Go toolchain on `PATH` (the binary is built into `/tmp/hubsync/demo/hubsync`).
- `curl` for the self-check.
- Node and npm are optional. If `internal/console/webui/dist/index.html` is missing and node/npm are present, the script runs `scripts/build-web.sh` first (a few minutes). If node/npm are absent it prints a note and skips the build; the hub still serves `/console/` with the built-in "not built" page.
- Ports `PG_PORT` (default `56171`), `HUB_PORT` (default `18443`) and `ADMIN_PORT` (default `19090`) must be free, and `SPOKES` must be at least 5 (default 6, maximum 50).

## Start

```sh
make demo SPOKES=6 PG_PORT=56171 HUB_PORT=18443 ADMIN_PORT=19090
```

Defaults are the values shown, so plain `make demo` works too. The script prints the console URL, the initial username and password (taken from the `hubsync console: initial login` line in `/tmp/hubsync/demo/logs/hub.log`), the process PIDs, the log directory and how to stop.

What it does, in order:

1. Builds the web console when needed and builds `cmd/hubsync` to `/tmp/hubsync/demo/hubsync`.
2. Starts one container named `hubsync-demo-pg-<PG_PORT>` (same flags as `scripts/itest-shared.sh`, throwaway, no volume), creates the hub database and one database per spoke, and loads `deploy/seed/schema_hub.sql` / `deploy/seed/schema_store.sql`.
3. Writes hub and agent configs under `/tmp/hubsync/demo/config`, runs `admin init` on every node, registers the spokes on the hub with mode `0400` token files under `/tmp/hubsync/demo/secrets`, records a `node_meta:<node>` zone (`zone-a`/`zone-b`/`zone-c` cycling) and `demo` tag in hub `hs_meta`, applies `deploy/sync.yaml` with `--confirm`, and installs capture on the hub (`admin capture install --all`).
4. Starts the hub (`127.0.0.1:<HUB_PORT>` public, `127.0.0.1:<ADMIN_PORT>` admin and `/console/`).
5. Starts one agent per spoke. Each agent's first `/hello` syncs the config, installs capture and runs the snapshot load; the script waits for every spoke to be `active`, then runs `admin capture install --all` and `admin capture verify` on each spoke database as well.
6. Seeds the demo conditions (below) and starts `scripts/demo/traffic.sh`, which writes at a few ops per second: products on the hub (catalog, hub to store) and sales on the spokes in rotation (trading, store to hub).
7. Prints the summary and exits, leaving the fleet running in the background.

## Seeded conditions

The first five spokes have fixed roles; extra spokes are healthy live spokes:

| Spoke | Condition | How it is created | Console view |
| --- | --- | --- | --- |
| `store-1`, `store-2` | LWW conflict | The same `public.customer` row is inserted on the hub and updated on both spokes once both have it; the conflict is written to hub `hs_conflict_log` | Conflicts page, conflict counts |
| `store-3` | Failing change | An artificial `CHECK (sku NOT LIKE 'POISON-%')` constraint is added on that spoke's `public.product` only, then the hub inserts a product with SKU `POISON-DEMO`; the hub-to-store catalog batch fails and is marked `failed` with `last_error` in hub `hs_batch` | Spokes list `failing`, Errors page, failed batch actions |
| `store-4` | Disconnected | Its agent process is stopped after the initial load; the console marks it disconnected once `last_seen` is older than 60 s (the agent process is intentionally not running) | Spokes list `disconnected` |
| `store-5` | Paused | Hub `hs_node.status` is set to `disabled` (the same update as console Pause sync; there is no `admin node pause` CLI command) | Spokes list `disabled` |
| Others | In sync | Normal agents and traffic | Overview, Performance, Spokes detail |

There is no live console command for pausing a node on the CLI; the console button and the script both write `hs_node.status = 'disabled'`.

## Self-check

```sh
scripts/demo-fleet.sh --check
```

It reads `/tmp/hubsync/demo/state.env` and verifies:

- the hub `/readyz` returns 200;
- `/console/` on the admin listener returns 200;
- hub `hs_node` has `SPOKES + 1` rows (`hub` plus one row per store);
- every activated agent's `last_seen` is recent (paused spoke reported separately; the intentionally stopped spoke's agent must not be running);
- a row inserted into `public.customer` on one spoke appears on another spoke within 60 s (store-to-store relay through the hub).

It also prints an informational line with the seeded conditions (paused node, failed batch count, conflict log count). Exit status is 0 only when every check passes.

## Stop and clean up

```sh
make demo-down
```

The script reads the state file, terminates only processes named by pidfiles in `/tmp/hubsync/demo/pids` (and only if their command line belongs to the demo binary or `scripts/demo/traffic.sh`), removes the `hubsync-demo-pg-<PG_PORT>` container and its databases, and removes the state, pid, config and secret directories. Logs stay under `/tmp/hubsync/demo/logs` for post-mortem; the built binary and web build stay for faster restarts.

Starting `make demo` while a fleet is still marked running (state file, live pidfile or container present) fails fast with a message to run `make demo-down` first.

## Layout under /tmp/hubsync/demo

| Path | Contents |
| --- | --- |
| `hubsync` | Built binary |
| `state.env` | Ports, container name, seeded node names; removed by `demo-down` |
| `config/` | Generated `hub.yaml` and `store-N.yaml`; removed by `demo-down` |
| `secrets/` | Mode `0400` token files; removed by `demo-down` |
| `pids/` | `hub.pid`, `agent-store-N.pid`, `traffic.pid`; removed by `demo-down` |
| `logs/` | `hub.log`, `agent-store-N.log`, `traffic.log`, `setup.log`, `build.log` |
| `web-build.log` | Output of `scripts/build-web.sh` when the console was rebuilt |

## Troubleshooting

- **Port already in use:** choose other `PG_PORT`, `HUB_PORT` or `ADMIN_PORT` values; the script fails before starting anything.
- **Console shows "not built":** node/npm were absent when the demo started. Install node/npm and rerun after `make demo-down`; the script rebuilds the web console when `internal/console/webui/dist/index.html` is missing.
- **Failing spoke blocked too much traffic:** the catalog channel for `store-3` stays blocked until the poison batch is retried or skipped; other channels and spokes keep flowing. Use the console batch actions or `hubsync admin batch retry`/`skip` with `--config /tmp/hubsync/demo/config/hub.yaml`.
- **Agent stopped on purpose:** `store-4`'s agent is killed as part of the demo; its local sales accumulate in its outbox, which is expected.
- **Plaintext listeners:** only `127.0.0.1` is bound; this demo is local only and not a production configuration.
