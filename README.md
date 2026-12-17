<img src="assets/icon.svg" width="64" height="64" alt="">

# HubSync

Hubsync is a Go service that replicates row-level changes between one central
PostgreSQL hub and many spoke PostgreSQL databases (stores, branches) over
HTTPS, with store-and-forward delivery. It is a Postgres-only, purpose-built
subset of SymmetricDS: most "multi-master" traffic becomes two one-way flows
governed by ownership rules instead of a conflict-resolution engine.

The normative contract is [`docs/spec.md`](docs/spec.md) (DDL in section 3,
wire format in section 7). For a one-page map, start with
[`docs/architecture.md`](docs/architecture.md); for the full documentation
index see [`docs/README.md`](docs/README.md).

## Status and features

Implemented on this branch:

- **Capture and ordering**: row and statement capture triggers writing
  `hs_outbox`/`hs_txn` in the application transaction; per-node commit ticket
  giving every capturing transaction a commit number in true commit order;
  whole-transaction batches, stop-and-wait resend and idempotent apply via
  `hs_applied_batch` (spec §4, §5, §8).
- **Channels and routing**: per-channel cursors, priorities, batch limits and
  reserved hub workers; declarative `sync.yaml` with `admin plan`/`admin apply`;
  route filters, origin exclusion, hub relay for `store->store`; ownership
  model with last-write-wins (`hs_touch`, soft delete, `hs_conflict_log`) on
  explicitly shared tables (spec §6, §8).
- **Transport and security**: spoke-initiated HTTPS with TLS 1.2+, hashed node
  tokens in a `0400` file, token rotation with grace (`admin node token rotate`),
  `admin security check`, streamed NDJSON with zstd or gzip, strict error
  envelope, `schema_mismatch` hold, optional `/v1/hello` telemetry (spec §7;
  [`docs/security.md`](docs/security.md)).
- **Apply, load and resync**: staging with `COPY`, collapse-and-apply fast path
  with sequential fallback, dead-letter storage/model and `admin deadletter`
  commands (transaction bisection is implemented in `internal/apply`;
  `hub.on_row_error` is written to `hs_meta` when the hub starts and
  `agent.on_row_error` applies on spokes, see the blocked-channel runbook),
  snapshot initial load, `admin backfill`, `admin node reload`,
  `admin rewind` and `admin verify` (spec §8, §9).
- **Operations**: janitor partition creation/DEFAULT repair/purge, per-node lag,
  backlog and batch metrics, admission control and `429 channel_busy`,
  structured `slog` logs with no row contents, web console mounted on the hub
  admin listener with generated first-run credentials and
  `admin console reset-password` (spec §10; runbooks in
  [`docs/runbooks/`](docs/runbooks/)).
- **CLI and migrations**: one `hubsync` binary with `hub`, `agent` and `admin`
  commands; embedded goose migrations for all `hs_*` tables; no Postgres
  extensions (spec §3, §11).

Out of scope for v1 (spec §1): databases other than PostgreSQL 14 or newer,
automatic DDL replication, tables without a primary key, partitioned tables,
large objects and `TRUNCATE`, multiple or cascading hubs, CRDTs and sub-second
latency. (The operator web console is an additive UI, D-026.) Design targets (up to 500 spokes,
50 rows/s per spoke, 100,000-line stocktakes with a 30,000-row posting,
10,000 rows/s aggregate hub apply, p95 trading latency under 30 s including
stocktake nights, 7-day spoke outage tolerance) are assumptions in spec §1;
measured results and approved deviations are recorded in
CHANGELOG.md and
[`docs/benchmarks/`](docs/benchmarks/README.md). Open decisions and deviations
are tracked there and in [`CHANGELOG.md`](CHANGELOG.md).

## Architecture at a glance

Every node runs the same `hubsync` binary as `hub` or `agent` and owns a local
PostgreSQL database with application tables plus the `hs_*` control tables.
Spokes initiate every connection to the hub; hub processes are stateless in
front of one PostgreSQL primary. Capture triggers write outbox rows and
register the transaction; the commit ticket assigns the commit number at
commit; batches contain whole transactions per channel and peer; the applier
stages, collapses and applies a batch in one transaction and records
`hs_applied_batch`; the hub router excludes the origin and relays
`store->store` rows with their original origin; the janitor keeps partitions
and drops fully acked days. See [`docs/architecture.md`](docs/architecture.md)
for the diagram, data flow and crash behaviour.

## Quick start

The checked-in Compose stack in [`deploy/`](deploy/) runs two hub processes
behind HAProxy, PostgreSQL 18 hub and spokes (including PostgreSQL 16), a
toxiproxy link-fault proxy and two agents with the demo POS schema.
[`docs/quickstart.md`](docs/quickstart.md) walks through it from zero: build the
image (`make image`), start the databases, `admin init` each node, start the
hubs, register the spoke token, run `admin plan` / `admin apply --confirm`,
install hub capture triggers, start the agent, load the demo data, write a row
on the spoke and read it on the hub, and open the web console.

Stop the stack with `docker compose -f deploy/docker-compose.yml down -v`.
The stack publishes fixed loopback host ports `18443` and `19090`-`19093`; free
them first if another stack is running ([troubleshooting](docs/troubleshooting.md)).

## Web console

The hub serves the web console under `/console/` on its admin listener
(`hub.admin_listen`, default `127.0.0.1:9090`; Compose publishes hub-1 at
`http://127.0.0.1:19090/console/`) or on `hub.console.listen` when set. On
first start it creates user `admin` with a random password, logs it once in the
hub log (`console: initial credentials generated` plus a plain stderr line
`hubsync console: initial login admin / <password> ...`) and forces a password
change at first login; `hubsync admin console reset-password` recovers a
forgotten password. The SPA is built from `web/` by `make web`
(`scripts/build-web.sh`) and embedded; without `web/` the binary still serves a
built-in "not built" page. See the [quickstart console section](docs/quickstart.md#web-console),
the [console runbook](docs/runbooks/console.md) and the
[security model](docs/security.md).

## Configuration

Each process reads one YAML file: `--config`, then `HUBSYNC_CONFIG`, then
`/etc/hubsync/config.yaml`. Every field can be overridden by an environment
variable named `HUBSYNC_` plus the upper-cased field path with `.` replaced by
`__` (for example `HUBSYNC_HUB__APPLY_WORKERS=32`); unknown YAML fields and
unknown `HUBSYNC_*` variables are rejected. Secrets are read from files, never
inline: `database_url_file`, `agent.token_file` and the TLS files. Relative
`*_file` paths resolve against the config file's directory. Non-secret values
are logged with the database password and agent token redacted.

Key settings (full table and validation in spec §10 and
[`docs/cli.md`](docs/cli.md)):

| Key | Summary |
| --- | --- |
| `node_id`, `role` | `hub` must use `node_id: hub`; agents use their spoke id; role is `hub` or `agent`. |
| `database_url` / `database_url_file` | Exactly one; PostgreSQL DSN. |
| `log.level`, `log.format`; `compression` | `debug`/`info`/`warn`/`error`, `json`/`text`; `zstd` or `gzip`. |
| `agent.hub_url`, `agent.token_file`, `agent.tls_ca_file` | HTTPS hub URL, mode `0400` token file, optional extra CA bundle (TLS is never disabled). |
| `agent.poll_interval`, `agent.max_parallel_channels`, `agent.max_attempts` | Defaults `5s`, `2`, `10`. |
| `hub.listen`, `hub.admin_listen`, `hub.tls_*` | Public HTTPS listener, loopback/private admin listener, TLS cert/key (required unless insecure plaintext is explicitly enabled). |
| `hub.apply_workers`, `hub.channel_backlog_limit`, `hub.max_outbox_age`, `hub.max_concurrent_loads`, `hub.load_ttl`, `hub.token_grace`, `hub.on_row_error` | Tuning and safety limits; defaults `16`, `2000000`, `168h`, `2`, `30m`, `24h`, `block` (spec §10). |
| `hub.console.*` | `enabled`, `listen`, `environment`, `lag_target`, `public_url` for the web console. |

Channels, tables and routes are not in the process YAML: they are written to
the hub database from `sync.yaml` with `hubsync admin plan -f` /
`hubsync admin apply -f` (see [`deploy/sync.yaml`](deploy/sync.yaml) and the
[sync configuration runbook](docs/runbooks/sync-config.md)). Database-level
settings (`hubsync.node_id`, `hubsync.max_txn_rows` default 500,000,
`hubsync.cross_channel` default `reject`) are set once per database by
`hubsync admin init` (spec §4, §10). PostgreSQL tuning starting points are in
spec §10 and [`docs/benchmarks/TUNING.md`](docs/benchmarks/TUNING.md).

## CLI, metrics and docs

The complete CLI reference generated from the binary's `--help` output is
[`docs/cli.md`](docs/cli.md); `make docs-check` fails if it is stale and checks
doc links and `make` targets. Entry points: `hubsync hub --config ...`,
`hubsync agent --config ...`, and `hubsync admin` (`init`, `migrate`,
`node register|reload|token rotate|show`, `plan`, `apply`,
`capture install|verify|remove`, `backfill`, `batch list|retry|skip`,
`deadletter list|show`, `ownership check`, `rewind`, `verify`, `security check`,
`console reset-password`).

Prometheus metrics are exposed on the admin listener only (`/metrics`): the hub
exports its SQL-backed collector, push/admission/apply metrics and Go/process
collectors; agents export push, pull, load, config-drift and janitor metrics.
Exact names and registering files are in spec §10, the code under `internal/`,
and the [alerts runbook](docs/runbooks/alerts.md). The spec §10 batch metrics
(`hubsync_batches_total{channel,direction,result}`,
`hubsync_rows_applied_total{channel,table,path}`,
`hubsync_apply_duration_seconds{channel}`) are exported, and rules and
dashboards use them. `hubsync_rows_skipped_total{channel,table,reason}` counts
pushed rows the hub skipped because the table has no route from the node's
group to the hub. The pre-spec names (`hubsync_push_batches_total`,
`hubsync_pull_batches_total`, `hubsync_apply_path_total`,
`hubsync_push_duration_seconds`) stay exported for one release and are
deprecated.

Documentation:

- [Documentation index](docs/README.md)
- [Architecture](docs/architecture.md), [Quick start](docs/quickstart.md),
  [Troubleshooting](docs/troubleshooting.md), [Glossary](docs/glossary.md),
  [FAQ](docs/faq.md)
- [Engineering spec](docs/spec.md) — normative DDL (section 3), wire format
  (section 7), operations (section 10) and milestones
- [Security model](docs/security.md) and [CLI reference](docs/cli.md)
- Runbooks: [add a spoke](docs/runbooks/add-a-spoke.md),
  [schema migration](docs/runbooks/schema-migration.md),
  [blocked channel](docs/runbooks/blocked-channel.md),
  [stocktake night](docs/runbooks/stocktake-night.md),
  [hub restore](docs/runbooks/hub-restore.md),
  [hub failover](docs/runbooks/hub-failover.md),
  [spoke replacement](docs/runbooks/spoke-replacement.md),
  [sync configuration](docs/runbooks/sync-config.md),
  [alerts](docs/runbooks/alerts.md), [web console](docs/runbooks/console.md),
  [soak](docs/runbooks/soak.md)
- Process and history: [CHANGELOG.md](CHANGELOG.md),
  [DECISIONS.md](CHANGELOG.md),
  [TASKS.md](CHANGELOG.md), [AGENTS.md](AGENTS.md),
  [PLAYBOOK.md](CHANGELOG.md)

## Development

```sh
make build        # static ./bin/hubsync with main.version stamped
make version      # prints the stamped version (hubsync --version)
make test         # unit tests, race enabled, under 30 s
make lint         # golangci-lint
make itest PKG=./internal/...       # integration tests (testcontainers Postgres)
make itest-shared PKG=./internal/... # one shared Postgres (HS_PG_PORT/HS_PG_DSN)
make smoke        # Docker Compose smoke suite
make sim SEEDS=20 # deterministic simulator
make sim-db SEEDS=10
make bench / make bench-full / make soak HOURS=72 / make ha
make restore-rehearsal
make web          # build the embedded console from web/
make release      # static linux/amd64 + linux/arm64 binaries and SHA256SUMS in dist/
make image        # hubsync:dev from Dockerfile
make docs-check   # CLI docs freshness + doc links/targets
make ci           # lint, test, itest, image, smoke, sim
```

`make release` builds static binaries with `CGO_ENABLED=0`, `-trimpath` and
`-ldflags "-s -w -X main.version=<VERSION> -X main.commit=<sha> -X main.date=<RFC3339>"`
(default `VERSION=dev`; set `VERSION=v1.2.3` and `COMMIT`/`DATE` for a tag).
The binary exposes `hubsync --version` and any stamped commit/date. `make
image` builds `hubsync:dev` from the [`Dockerfile`](Dockerfile): a static
distroless image running as `nonroot` with a built-in `/healthcheck` that
probes the admin listener's `/healthz` on port 9090 or 9091 (override with
`HUBSYNC_HEALTHCHECK_URL`). Deployment assets live in `deploy/` (`config/`,
`seed/`, `observability/`, `haproxy/`, `toxiproxy/`) and release automation in
[`.github/workflows/release.yml`](.github/workflows/release.yml).