# Hubsync documentation

Index of onboarding guides, the normative contract, operator runbooks and
deployment assets.

## Getting started

| Document | What it covers |
| --- | --- |
| [Architecture](architecture.md) | One-page overview with diagram: hub, spokes, channels, outbox, batches, cursors, ack/purge, the commit ticket and why, data flow of a change from a spoke to another spoke, crash behaviour, and where each spec section lives. |
| [Quick start](quickstart.md) | Zero to a running hub, one spoke and a visible replicated row using the Compose stack in `deploy/` and `make`; includes the web console URL, first-run password location, forced change and reset command. |
| [Troubleshooting](troubleshooting.md) | Symptom, cause, check and fix for blocked channels, `schema_mismatch`, rejected tokens, clock skew, capture drift, disk/outbox pressure, stuck loads, `429 channel_busy` and Compose port conflicts. |
| [Glossary](glossary.md) | Hubsync terms from the spec vocabulary: node, origin, outbox, batch, cursor, commit ticket, channel, route, relay, LWW, purge, load and more. |
| [FAQ](faq.md) | Why the commit ticket exists, ordering and idempotency, conflicts, schema changes, offline spokes, stocktakes, limits and console. |
| [Integration guide](integration.md) | What an application team must do before syncing a schema: table requirements and table-name spelling, ownership, conflicts and LWW, poison rows, migrations, generated/identity columns, idempotency, transaction and bulk-load limits, clocks, monitoring, console and local testing with `make demo`. |
| [Security model](security.md) | Tokens and rotation/grace, TLS, database roles, web console credentials/sessions, log scrubbing, security and ownership check commands. |

## Contract and process

- [Engineering spec](spec.md) — normative DDL (section 3), wire format (section 7), operations (section 10), testing (section 12) and milestones (section 13).
- [CLI reference](cli.md) — generated from the binary's `--help` output by `scripts/gen-cli-docs.sh`; `make docs-check` fails if it is stale.
- [Changelog](../CHANGELOG.md) — milestone history and known limitations.
- [Root README](../README.md) — overview, feature/status list, configuration summary and metrics pointers.

## Runbooks

Operator procedures. Each runbook lists a `Status:` line per `hubsync`
command it uses. The generated [CLI reference](cli.md) is the authoritative
list of commands and flags on this branch; where a runbook's status note and
the CLI differ, check `hubsync <command> --help` and `docs/cli.md`.

| Runbook | Purpose |
| --- | --- |
| [getting-started-your-schema.md](runbooks/getting-started-your-schema.md) | From your own schema to a hub and one spoke with `init`, `admin tables discover` and `status`; the friendly error hints. |
| [add-a-spoke.md](runbooks/add-a-spoke.md) | Register a node, deliver its token (`0400`), configure the agent, first `/hello`, initial load and verification. |
| [schema-migration.md](runbooks/schema-migration.md) | Expand and contract migrations across hub then spokes, regenerate statement-mode triggers and run `capture verify`. |
| [blocked-channel.md](runbooks/blocked-channel.md) | Find a failed batch in `hs_batch`, read `last_error`, `admin batch retry` or `skip`, `dead_letter`, and who/when logging. |
| [stocktake-night.md](runbooks/stocktake-night.md) | Stocktake priority 90, reserved workers, `429 channel_busy`, staggering, backlog metrics and normal lag. |
| [hub-restore.md](runbooks/hub-restore.md) | PITR restore, `admin rewind`, `admin node reload`, harmless duplicates and `admin verify`. |
| [hub-failover.md](runbooks/hub-failover.md) | Kill the primary, promote the standby, re-point and restart the stateless hubs, agents recover unchanged, post-failover checks. |
| [spoke-replacement.md](runbooks/spoke-replacement.md) | Restored spoke reload, token rotation with `token_grace`, and decommissioning an old node. |
| [sync-config.md](runbooks/sync-config.md) | The `sync.yaml` git workflow: `admin plan -f`, `admin apply -f`, risk table, `--confirm`, backfill after enabling routes. |
| [alerts.md](runbooks/alerts.md) | Every alert in spec section 10 with metric expression, threshold and first three checks. |
| [console.md](runbooks/console.md) | Web console listener, first-run login, password change/reset, TLS proxy placement, "not collected" fields and SPA build. |
| [tls.md](runbooks/tls.md) | Generate, install and rotate the hub certificate and the agent CA file (restart required, no reload), `doctor` TLS checks and the exact error string of every TLS failure. |
| [soak.md](runbooks/soak.md) | Long-running soak driver against the shared Postgres, epochs, faults, invariants and result files. |
<<<<<<< HEAD
| [postgres-versions.md](runbooks/postgres-versions.md) | Integration suite results against PostgreSQL 14, 16 and 17: commands, exact `SELECT version()`, per-package results, failure classification and the evidence for the minimum supported version. |
=======
| [limits.md](runbooks/limits.md) | Measured limits (rows per transaction, row size, names, channels, spokes), what happens when exceeded, error text, knobs and open bugs. |
>>>>>>> this branch

## Deployment and development

- [`deploy/`](../deploy/) — Compose stack, hub/agent configs (`config/`), `sync.yaml` example, dev secrets note, HAProxy, toxiproxy, seed schemas, observability configs.
- [`Makefile`](../Makefile) targets: `lint`, `test`, `itest PKG=...`, `itest-shared PKG=...`, `smoke`, `sim SEEDS=...`, `sim-db SEEDS=...`, `bench`, `bench-full`, `soak`, `ha`, `restore-rehearsal`, `build`, `release`, `version`, `docs-check`, `image`, `web`, `migrate-up`, `up`, `down`, `logs`, `psql`, `reset`, `cover`, `ci`.
- [`AGENTS.md`](../AGENTS.md) — repository conventions and process rules.
- [`.github/workflows/release.yml`](../.github/workflows/release.yml) — tag-triggered release workflow (static binaries, GitHub release, multi-arch GHCR image).
- [`docs/benchmarks/`](benchmarks/README.md) — capture, commit-ticket, apply and tuning measurements and results.
