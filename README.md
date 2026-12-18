<img src="assets/icon.svg" width="64" height="64" alt="">

# Hubsync

Hubsync replicates row-level changes between one central PostgreSQL database
(the hub) and many spoke databases (stores, branches) over HTTPS. Spokes dial
the hub, so they can sit behind NAT, and changes are stored and forwarded when
a link is down.

It is a Postgres-only, much smaller cousin of SymmetricDS. Instead of a
conflict-resolution engine, most traffic is split into one-way flows with a
clear owner, and last-write-wins is available for the few tables that really
are shared.

Written in Go. One static binary, no Postgres extensions.

## How it works

- **Capture.** Triggers on your tables write to an outbox inside the
  application's own transaction.
- **Ordering.** A per-node commit ticket numbers transactions in true commit
  order, and batches always contain whole transactions.
- **Delivery.** Agents push batches to the hub and pull the hub's. Resends are
  safe because applying a batch is idempotent.
- **Routing.** Channels and routes live in a `sync.yaml` you check into git.
  The hub can relay spoke-to-spoke changes.
- **Operations.** Partition janitor, lag and backlog metrics, dead-letter
  handling, and a web console on the hub's admin listener.

[`docs/architecture.md`](docs/architecture.md) has the diagram and the crash
behaviour. [`docs/spec.md`](docs/spec.md) is the full design.

## Not in scope

Databases other than PostgreSQL 14+, automatic DDL replication, tables without
a primary key, partitioned tables, large objects, `TRUNCATE`, multiple or
cascading hubs, CRDTs, and sub-second latency.

The sizing target is about 500 spokes at 50 rows/s each, with 10,000 rows/s
aggregate apply on the hub. Measured numbers are in
[`docs/benchmarks/`](docs/benchmarks/README.md).

## Try it

You need Go, Docker with Compose v2, and `make`.

```sh
make demo        # throwaway Postgres, a hub, a few agents and sample traffic
make demo-down
```

Or run the full Compose stack (two hubs behind HAProxy, two spokes, Prometheus
and Grafana). Dev secrets are generated locally on first run:

```sh
make image
make up
```

[`docs/quickstart.md`](docs/quickstart.md) walks through it step by step, from
`admin init` to writing a row on a spoke and reading it on the hub.

Using your own schema? Start with
[`docs/runbooks/getting-started-your-schema.md`](docs/runbooks/getting-started-your-schema.md)
and the [integration guide](docs/integration.md).

## Configuration

Each process reads one YAML file (`--config`, then `HUBSYNC_CONFIG`, then
`/etc/hubsync/config.yaml`). Any field can be overridden with an environment
variable, for example `HUBSYNC_HUB__APPLY_WORKERS=32`. Secrets (database URL,
agent token, TLS keys) are read from files, never inline.

Channels, tables and routes are not in that file. Write them in `sync.yaml`
(see [`deploy/sync.yaml`](deploy/sync.yaml)) and apply them with
`hubsync admin plan -f` and `hubsync admin apply -f`.

The full key list is in spec §10 and the [CLI reference](docs/cli.md).

## Web console

The hub serves a console at `/console/` on its admin listener (default
`127.0.0.1:9090`). On first start it creates an `admin` user with a random
password, logs it once, and forces a change at first login.
`hubsync admin console reset-password` recovers a lost one. See the
[console runbook](docs/runbooks/console.md).

## Development

```sh
make build            # static ./bin/hubsync
make test             # unit tests, race detector on
make lint             # golangci-lint
make itest PKG=./internal/admin/...   # integration tests (testcontainers)
make smoke            # Compose smoke suite
make sim-db SEEDS=3   # real-Postgres simulator (needs HS_PG_DSN; see Makefile)
make sim SEEDS=20     # in-memory simulator skeleton (invariant stubs)
make web              # build the embedded console from web/
make docs-check       # CLI docs freshness and doc links
make ci               # lint, test, itest, image, smoke, sim (skeleton)
```

Integration tests need Docker. `make itest-shared` reuses one Postgres
container across packages and is much faster for iterating. `make sim-db` runs
the real-Postgres simulator (in-process hub and agents) against a disposable
server named by `HS_PG_DSN`; `scripts/itest-shared.sh up` starts one. The
[`Makefile`](Makefile) has the rest (benchmarks, soak, fuzzing, restore and
failover rehearsals).

Layout: `cmd/hubsync` is the CLI, `internal/` holds the packages (`capture`,
`outbox`, `apply`, `route`, `wire`, `hub`, `agent`, `admin`, `console`, ...),
`sql/` and `migrations/` hold all SQL, and `web/` is the console frontend.

Conventions that matter when contributing: pass `context.Context` first, take
time and randomness from `internal/clock`, wrap errors with `%w`, keep SQL in
`sql/*.sql`, never log row contents, and keep values as JSON text on the wire
(never decode numbers to `float64`).

## Documentation

Everything is indexed in [`docs/README.md`](docs/README.md): architecture,
quick start, troubleshooting, glossary, FAQ, security model, the CLI
reference, and the operator runbooks.

Releases are built by [`release.yml`](.github/workflows/release.yml): static
linux amd64 and arm64 binaries with checksums, plus a multi-arch image on
GHCR. See [`CHANGELOG.md`](CHANGELOG.md).
