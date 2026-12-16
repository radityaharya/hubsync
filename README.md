<img src="assets/icon.svg" width="64" height="64" alt="">

# HubSync

Hubsync is a Go service that replicates row-level changes between one central PostgreSQL hub and many spoke PostgreSQL databases (stores, branches) over HTTPS, with store-and-forward delivery. It is a Postgres-only, purpose-built subset of SymmetricDS, designed so that most "multi-master" traffic becomes two one-way flows governed by ownership rules instead of a conflict-resolution engine.

Spokes initiate every connection to the hub, so spokes need only outbound HTTPS and the hub processes are stateless in front of one PostgreSQL primary. Capture triggers on every node write row changes to daily-partitioned `hs_outbox` rows and register each capturing transaction in `hs_txn`; a per-node commit ticket assigns each transaction a commit number at commit time, batches contain whole transactions only, and channels with their own cursors and priorities keep bulk stocktake work from delaying sales traffic. Data moves as newline-delimited JSON over HTTPS (zstd or gzip), the receiver streams a batch into a staging table with `COPY`, collapses changes per primary key and applies them set-based with a sequential fallback, writes `hs_applied_batch` in the same transaction for idempotency, and the hub relays `store->store` rows through its own outbox using the original `origin`; ownership is enforced by database privileges, with timestamp last-write-wins and soft delete only on explicitly shared tables. The design uses plain SQL triggers and `pgx` with no extensions (targeting RDS, Cloud SQL, Azure and self-managed PostgreSQL 14 or newer), keeps all durable state in PostgreSQL, and exposes per-node lag, backlog and batch metrics as Prometheus metrics.

Out of scope for v1 are databases other than PostgreSQL, automatic DDL replication (schema changes ship through the deploy pipeline), tables without a primary key, partitioned tables, large objects and `TRUNCATE`, a web UI, multiple or cascading hubs, CRDTs and sub-second latency. Assumed design targets are up to 500 spokes per hub, 50 rows/s sustained normal trading writes per spoke, stocktake bursts of 100,000 count lines followed by one 30,000-row posting transaction, 10,000 rows/s aggregate hub apply throughput, p95 trading latency under 30 s (including stocktake nights), 7-day spoke outage tolerance, and a row-mode capture overhead target of under 15% on a single-row write (statement mode under 2x the bare statement time on a 30,000-row update).

## Architecture

```text
                         +----------------------------------------------+
                         | hub process(es): stateless, 2+ behind a LB   |
  hubsync admin CLI ---> |  public HTTPS :8443        admin HTTP :9090 |
                         |  /v1/hello  /v1/push       /healthz /readyz  |
                         |  /v1/pull   /v1/ack        /metrics          |
                         |  /v1/config /v1/load/*                       |
                         +----------------------+-----------------------+
                                                |
                                                v
                                   +-----------------------------------+
                                   | hub PostgreSQL (primary+standby)  |
                                   |  application tables + hs_* tables |
                                   |  hs_outbox (daily partitions)     |
                                   |  hs_txn  hs_batch  hs_cursor      |
                                   |  hs_route hs_channel hs_table     |
                                   +------^---------------------+------+
                                          |                     |
        spoke-initiated HTTPS             |                     |  spoke-initiated HTTPS
        POST /v1/hello                    |                     |  GET /v1/pull then POST /v1/ack
        POST /v1/push (store -> hub)      |                     |  (hub -> store; relay store -> store)
        POST /v1/load/begin|finish        |                     |
                         +----------------+----+       +--------+------------+
                         | store-1 agent       |       | store-2 agent       |
                         | + spoke PostgreSQL  |       | + spoke PostgreSQL  |
                         |  app tables + hs_*  |       |  app tables + hs_*  |
                         |  capture -> outbox  |       |  capture -> outbox  |
                         |  janitor every 5m   |       |  janitor every 5m   |
                         +---------------------+       +---------------------+
```

Every node runs the same `hubsync` binary as either `hub` or `agent`, with its own PostgreSQL database. On each node, capture triggers write changes into `hs_outbox` and register the transaction in `hs_txn`; the commit ticket assigns the commit number at commit. The outbox reader cuts whole-transaction batches per peer and channel in commit order; the hub decides targets with route predicates, excludes the origin, and relays `store->store` rows into the hub outbox with the original origin. The sender streams batches to the hub (`/v1/push`) or the agent pulls and acknowledges hub batches (`/v1/pull`, `/v1/ack`); the applier stages, collapses and applies each batch in one transaction and records `hs_applied_batch`. The janitor creates future daily partitions, repairs DEFAULT-partition rows, drops fully acked partitions and cleans old batch rows; the administration CLI manages nodes, sync configuration, capture triggers, batches, dead letters, verification and rewinds. See [docs/spec.md](docs/spec.md) for the normative design.

## Web console

The hub process also serves the Hubsync web console on its admin listener under `/console/` (`GET /` redirects to `/console/`), and on `hub.console.listen` when that key is set. It shows overview, performance, spoke list and detail, errors, conflicts, config plan/apply and settings, backed by the same hub database and admin code path as the CLI. On first start the hub generates a random `admin` password, logs it once and requires a change at first login; `hubsync admin console reset-password` recovers a forgotten password. The SPA is built from `web/` by `make web` (`scripts/build-web.sh`) and embedded in the binary; without `web/` the Go build still works and `/console/` serves a built-in "not built" page. See the [console runbook](docs/runbooks/console.md) and [security model](docs/security.md).

## Quick start (Docker Compose)

Prerequisites: Docker Engine with Compose v2, `make`, and Go 1.26+ for local builds. The Compose stack in [deploy/docker-compose.yml](deploy/docker-compose.yml) runs two hub processes behind HAProxy, a hub Postgres 18, spoke Postgres 18 and 16, a toxiproxy link-fault proxy and two agents, with the demo POS schema from `deploy/seed/` and development-only tokens/TLS material from `deploy/secrets/README.md`.

```sh
make image
docker compose -f deploy/docker-compose.yml config >/dev/null
docker compose -f deploy/docker-compose.yml up -d --wait \
  pg-hub pg-store1 pg-store2 hub-1 hub-2 lb toxiproxy
docker compose -f deploy/docker-compose.yml exec -T hub-1 /hubsync admin node register \
  --node store1 --group store --token-file /etc/hubsync/secrets/store1.token
docker compose -f deploy/docker-compose.yml exec -T hub-1 /hubsync admin node register \
  --node store2 --group store --token-file /etc/hubsync/secrets/store2.token
docker compose -f deploy/docker-compose.yml up -d --wait agent-store1 agent-store2
curl --cacert deploy/secrets/tls.crt -fsS https://127.0.0.1:18443/healthz
curl -fsS http://127.0.0.1:19091/readyz
curl -fsS http://127.0.0.1:19092/readyz
```

The agents start after their node rows are registered because an early `/hello` gets `401 unauthorized` and the agent then waits 5 minutes. The hub admin listener is published on loopback only (`127.0.0.1:19090` for hub-1 and `127.0.0.1:19093` for hub-2) so the web console is reachable at `http://127.0.0.1:19090/console/`; metrics are scraped inside the Compose network (`deploy/observability/prometheus.yml`). Stop and remove the stack with:

```sh
docker compose -f deploy/docker-compose.yml down -v
```

The command sequence above was run against a fresh stack on 2026-12-16 (`docker compose -f deploy/docker-compose.yml config` and `make image` verify before the stack starts). `make image` built a 24.9 MB image; `docker run --rm hubsync:dev --version` printed `hubsync version dev`. The full sync configuration workflow (`admin init`, `plan`, `apply --confirm`) was also executed on that stack; the full spoke-to-hub demo data flow is **NOT RUN** because of the open `hs_table.pk_cols` gap noted in [deploy/seed/README.md](deploy/seed/README.md) and the [sync configuration runbook](docs/runbooks/sync-config.md).

Local build and test commands:

```sh
make build        # static ./bin/hubsync with main.version stamped
make version      # prints the stamped version (hubsync --version)
make test         # unit tests, race enabled
make lint         # golangci-lint
make release      # linux/amd64 + linux/arm64 binaries and SHA256SUMS in dist/
make docs-check   # verifies docs/cli.md is fresh and doc links/targets resolve
```

`make release` builds static binaries with `CGO_ENABLED=0`, `-trimpath` and `-ldflags "-s -w -X main.version=<VERSION> -X main.commit=<sha> -X main.date=<RFC3339>"` (default `VERSION=dev`; set `VERSION=v1.2.3` and `COMMIT`/`DATE` for a tag). The binary exposes `hubsync --version` (Cobra's version flag; there is no separate `version` subcommand in this build), printing the version and any stamped commit/date. `make image` builds `hubsync:dev` from the [Dockerfile](Dockerfile): a static multi-arch-capable distroless image running as the non-root `nonroot` user with a built-in `/healthcheck` that probes the admin listener's `/healthz` on port 9090 or 9091 (override with `HUBSYNC_HEALTHCHECK_URL`).

## CLI reference

The full CLI reference, generated from the binary's own `--help` output for `hubsync` and every `admin` subcommand, is [docs/cli.md](docs/cli.md). `make docs-check` fails if `docs/cli.md` is stale. Common entry points:

- `hubsync hub --config /etc/hubsync/config.yaml` and `hubsync agent --config /etc/hubsync/config.yaml`
- `hubsync admin init`, `admin node register|reload`, `admin migrate up|down|status`
- `hubsync admin plan -f sync.yaml`, `admin apply -f sync.yaml [--confirm]`
- `hubsync admin capture install|verify|remove`, `admin backfill`
- `hubsync admin batch list|retry|skip`, `admin deadletter list|show`
- `hubsync admin ownership check`, `admin rewind`, `admin verify`

`admin batch skip` requires `--confirm` (it exits 2 after printing a preview without it). `admin verify` exits 0 when all compared tables match, 3 when differences are found, and 1 on error; its flags are `--hub-dsn`, `--node-dsn`, `--node`, `--table` (repeatable), `--ranges`, `--where`, `--sample` (only 0 is supported) and `--json`. Commands not present on this branch: `admin node token rotate` and `admin security check` (planned for M4-security).

## Configuration

Each process reads one YAML file. Path resolution is `--config`, then `HUBSYNC_CONFIG`, then `/etc/hubsync/config.yaml`. Every field can be overridden by an environment variable named `HUBSYNC_` plus the upper-cased field path with `.` replaced by `__` (for example `HUBSYNC_HUB__APPLY_WORKERS=32`); unknown YAML fields and unknown `HUBSYNC_*` variables are rejected. Secrets are read from files, never inline: `database_url_file`, `agent.token_file` and the TLS files. Relative `*_file` paths are resolved against the directory containing the config file. Non-secret values are logged with the database password and agent token redacted.

| YAML key | Default | Notes / validation |
| --- | --- | --- |
| `node_id` | required | `^[a-z0-9][a-z0-9_-]{0,62}$`; must be `hub` for role `hub` and must not be `hub` for role `agent` |
| `role` | required | `hub` or `agent` |
| `database_url` | required (one of) | PostgreSQL DSN; exactly one of `database_url` and `database_url_file` must be set |
| `database_url_file` | required (one of) | file containing the DSN, trimmed; relative to the config directory |
| `log.level` | `info` | `debug`, `info`, `warn` or `error` |
| `log.format` | `json` | `json` or `text` |
| `compression` | `zstd` | `zstd` or `gzip` |
| `agent.hub_url` | required for agent | `https://` URL; `http://` only with `agent.insecure_plaintext: true` |
| `agent.token_file` | required for agent | mode `0400` file containing the node token; trimmed on load and never logged |
| `agent.tls_ca_file` | `""` (optional) | PEM bundle trusted for the hub certificate in addition to system roots; must exist if set; TLS is never disabled |
| `agent.admin_listen` | `127.0.0.1:9091` | admin listener for `/healthz`, `/readyz`, `/metrics` |
| `agent.insecure_plaintext` | `false` | allows an `http://` hub URL; tests only, never set in `deploy/` |
| `agent.poll_interval` | `5s` | must be at least `100ms` |
| `agent.max_parallel_channels` | `2` | must be at least 1 |
| `agent.max_attempts` | `10` | must be at least 1 |
| `hub.listen` | `:8443` | public HTTPS/TLS listener (plain HTTP only with `hub.insecure_plaintext`) |
| `hub.admin_listen` | `127.0.0.1:9090` | admin listener for `/healthz`, `/readyz`, `/metrics`; never public |
| `hub.tls_cert_file` | required for hub | must be set together with `hub.tls_key_file` unless `hub.insecure_plaintext: true`; file must exist |
| `hub.tls_key_file` | required for hub | must be set together with `hub.tls_cert_file`; file must exist |
| `hub.insecure_plaintext` | `false` | serves plain HTTP (tests only) |
| `hub.apply_workers` | `16` | must be at least 1; hub pool size is `apply_workers + 8` |
| `hub.channel_backlog_limit` | `2000000` | rows waiting per channel before `429 channel_busy`; at least 1 |
| `hub.max_outbox_age` | `168h` | at least `24h` |
| `hub.max_concurrent_loads` | `2` | at least 1; enforced at `/v1/load/begin` with `429 channel_busy` |
| `hub.load_ttl` | `30m` | must be positive; abandoned load snapshots release after this |
| `hub.on_row_error` | `block` | `block` or `dead_letter` (accepted by config validation; see runbooks for current dead-letter status) |
| `hub.token_grace` | `24h` | must not be negative |
| `hub.console.enabled` | `true` | serve the web console; `false` skips building it entirely |
| `hub.console.listen` | `""` | empty serves the console on `hub.admin_listen` under `/console/`; set to serve on its own address (uses `hub.tls_*` when set, else plain HTTP with a WARN) |
| `hub.console.environment` | `prod` | environment label shown in the console sidebar |
| `hub.console.lag_target` | `30s` | must be positive; lag target used by console views |
| `hub.console.public_url` | `""` | base URL in spoke install snippets; empty uses the request host |

Channels, tables and routes are not in the process YAML: they live in the hub database, written declaratively from `sync.yaml` with `hubsync admin plan -f` / `admin apply -f` (see the [configuration runbook](docs/runbooks/sync-config.md)). Database-level settings (`hubsync.node_id`, `hubsync.max_txn_rows` default 500,000, `hubsync.cross_channel` default `reject`) are set once per database by `hubsync admin init`. PostgreSQL tuning starting points are in spec section 10.

## Metrics

Both roles expose Prometheus metrics on their admin listener: the hub merges the SQL-backed operational collector with push/admission and Go/process collectors, and the agent exposes push, pull, load, config-drift and janitor metrics. Every `hubsync_*` metric registered in this branch is listed below with the file that registers it.

| Metric | Type | Labels | Registered in | Meaning |
| --- | --- | --- | --- | --- |
| `hubsync_outbox_rows` | gauge | `channel` | [internal/metrics/collector.go](internal/metrics/collector.go) | Rows in live outbox partitions by channel (exact count below 5,000,000 live rows, estimate above) |
| `hubsync_outbox_partitions` | gauge | none | [internal/metrics/collector.go](internal/metrics/collector.go) (hub) and [cmd/hubsync/janitor.go](cmd/hubsync/janitor.go) (agent) | Number of attached daily outbox partitions |
| `hubsync_default_partition_rows` | gauge | none | [internal/metrics/collector.go](internal/metrics/collector.go) (hub) and [cmd/hubsync/janitor.go](cmd/hubsync/janitor.go) (agent) | Rows in `hs_txn_default` plus `hs_outbox_default`; must be 0 |
| `hubsync_peer_lag_seconds` | gauge | `peer`, `channel` | [internal/metrics/collector.go](internal/metrics/collector.go) | Age in seconds of the oldest open batch for the peer and channel; 0 when none (interim F-002: uses `hs_batch.created_at`, not a transaction timestamp) |
| `hubsync_peer_backlog_rows` | gauge | `peer`, `channel` | [internal/metrics/collector.go](internal/metrics/collector.go) | Rows waiting for the peer by channel |
| `hubsync_peer_last_seen_timestamp` | gauge | `peer` | [internal/metrics/collector.go](internal/metrics/collector.go) | Unix timestamp of the last successful `/v1/hello` from the peer |
| `hubsync_commit_ticket_waiters` | gauge | none | [internal/metrics/collector.go](internal/metrics/collector.go) | Sessions waiting on the commit ticket advisory lock, sampled from `pg_locks` |
| `hubsync_clock_skew_seconds` | gauge | `peer` | [internal/hub/server.go](internal/hub/server.go) | Peer clock minus hub clock reported in `/v1/hello` |
| `hubsync_batches_total` | counter | `channel`, `direction`, `result` | [internal/apply/metrics.go](internal/apply/metrics.go), [internal/hub/push.go](internal/hub/push.go), [internal/agent/push.go](internal/agent/push.go), [internal/agent/pull.go](internal/agent/pull.go) | Spec section 10: batches by direction (`sent`, `received`, `applied`) and final result (`applied`, `duplicate`, `failed`); label meanings in [docs/runbooks/alerts.md](docs/runbooks/alerts.md) |
| `hubsync_rows_applied_total` | counter | `channel`, `table`, `path` | [internal/apply/metrics.go](internal/apply/metrics.go) | Spec section 10: rows applied by `fast` or `sequential` path (`fallback` counts as `sequential`) |
| `hubsync_apply_duration_seconds` | histogram | `channel` | [internal/apply/metrics.go](internal/apply/metrics.go) | Spec section 10: time to apply one batch, buckets 1 ms to 60 s |
| `hubsync_push_batches_total` | counter | `channel`, `result` | [internal/hub/server.go](internal/hub/server.go) (hub) and [internal/agent/push.go](internal/agent/push.go) (agent) | **Deprecated** (use `hubsync_batches_total`): pushed batches handled, by channel and result |
| `hubsync_push_duration_seconds` | histogram | `channel` | [internal/hub/server.go](internal/hub/server.go) | **Deprecated** (use `hubsync_apply_duration_seconds`): time spent applying one pushed batch on the hub |
| `hubsync_admission_total` | counter | `channel`, `result` | [internal/hub/admission.go](internal/hub/admission.go) | Hub admission decisions by channel and result |
| `hubsync_apply_workers_in_use` | gauge | `channel` | [internal/hub/admission.go](internal/hub/admission.go) | Hub apply worker slots currently held, by channel |
| `hubsync_apply_path_total` | counter | `path` | [internal/apply/apply.go](internal/apply/apply.go) | **Deprecated** (use `hubsync_rows_applied_total`): applied batches by apply path (`fast`, `sequential`, `fallback`) |
| `hubsync_conflicts_total` | counter | `table`, `decision` | [internal/apply/apply.go](internal/apply/apply.go) | LWW conflict decisions written to `hs_conflict_log` |
| `hubsync_relay_rows_total` | counter | `channel`, `table` | [internal/apply/apply.go](internal/apply/apply.go) | Rows relayed into the hub outbox by the applier |
| `hubsync_push_rows_total` | counter | `channel` | [internal/agent/push.go](internal/agent/push.go) | Rows pushed and acknowledged by the agent |
| `hubsync_pull_batches_total` | counter | `channel`, `result` | [internal/agent/pull.go](internal/agent/pull.go) | **Deprecated** (use `hubsync_batches_total`): pulled batches handled by the agent, by channel and result |
| `hubsync_load_rows_total` | counter | `table` | [internal/agent/load.go](internal/agent/load.go) | Rows copied into a spoke during a snapshot load |
| `hubsync_load_seconds` | histogram | none | [internal/agent/load.go](internal/agent/load.go) | Time spent executing one snapshot load on a spoke |
| `hubsync_capture_drift` | gauge | `table` | [internal/agent/config.go](internal/agent/config.go) | 1 when capture trigger reconciliation failed for a table, else 0 |

The pre-spec names marked deprecated stay exported for one release and are then removed; alert rules and dashboards already use the spec names. Operational queries and alert thresholds are in [docs/runbooks/alerts.md](docs/runbooks/alerts.md) and [docs/runbooks/stocktake-night.md](docs/runbooks/stocktake-night.md).

## Documentation and development

- [Engineering spec](docs/spec.md) — normative DDL (section 3), wire format (section 7), operations (section 10) and milestones.
- [Documentation index](docs/README.md) and [CLI reference](docs/cli.md).
- Runbooks: [add a spoke](docs/runbooks/add-a-spoke.md), [schema migration](docs/runbooks/schema-migration.md), [blocked channel](docs/runbooks/blocked-channel.md), [stocktake night](docs/runbooks/stocktake-night.md), [hub restore](docs/runbooks/hub-restore.md), [spoke replacement](docs/runbooks/spoke-replacement.md), [sync configuration](docs/runbooks/sync-config.md), [alerts](docs/runbooks/alerts.md), [web console](docs/runbooks/console.md).
- [CHANGELOG.md](CHANGELOG.md) — unreleased milestone history and known limitations; CHANGELOG.md, CHANGELOG.md, [AGENTS.md](AGENTS.md).
- Development commands: `make lint`, `make test`, `make itest PKG=./internal/...` (or `make itest-shared PKG=...` for one shared Postgres), `make smoke`, `make sim SEEDS=20`, `make sim-db SEEDS=10`, `make bench`, `make soak HOURS=72`, `make ci`. Deployment assets live in `deploy/` (`deploy/config/`, `deploy/seed/`, `deploy/observability/`, `deploy/haproxy/`, `deploy/toxiproxy/`), and release automation is in [.github/workflows/release.yml](.github/workflows/release.yml).