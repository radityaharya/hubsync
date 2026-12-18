# Hubsync documentation

## Start here

| Document | What it covers |
| --- | --- |
| [Architecture](architecture.md) | Hub, spokes, channels, outbox, batches, cursors, the commit ticket, how a change travels, and what survives a crash. |
| [Quick start](quickstart.md) | From zero to a replicated row using the Compose stack in `deploy/`. |
| [Integration guide](integration.md) | What an application team must do before syncing a schema. |
| [Troubleshooting](troubleshooting.md) | Symptom, cause and fix for the common failures. |
| [Glossary](glossary.md) | Node, origin, outbox, batch, cursor, channel, route, relay, LWW and more. |
| [FAQ](faq.md) | Ordering, idempotency, conflicts, schema changes, offline spokes, stocktakes. |
| [Security model](security.md) | Tokens and rotation, TLS, database roles, console credentials, log scrubbing. |

## Reference

- [Engineering spec](spec.md): the contract. DDL is in section 3 and the wire format in section 7.
- [Design notes](design/README.md): proposed designs for hub-assigned versions and conflict resolution, continuous anti-entropy, logical decoding, ingest/apply split and scale-out.
- [CLI reference](cli.md): generated from `--help` by `scripts/gen-cli-docs.sh`; `make docs-check` fails if it is stale.
- [`sync.schema.json`](sync.schema.json): JSON Schema for `sync.yaml`.
- [Benchmarks](benchmarks/README.md): capture, commit-ticket and apply measurements, plus PostgreSQL tuning.

## Runbooks

| Runbook | Purpose |
| --- | --- |
| [getting-started-your-schema](runbooks/getting-started-your-schema.md) | Your own schema to a hub and one spoke with `init`, `admin tables discover` and `status`. |
| [add-a-spoke](runbooks/add-a-spoke.md) | Register a node, deliver its token, configure the agent, initial load, verify. |
| [sync-config](runbooks/sync-config.md) | The `sync.yaml` git workflow: plan, apply, risk table, backfill. |
| [schema-migration](runbooks/schema-migration.md) | Expand and contract migrations across hub then spokes. |
| [blocked-channel](runbooks/blocked-channel.md) | Find a failed batch, read the error, retry or skip it. |
| [stocktake-night](runbooks/stocktake-night.md) | Priorities, reserved workers, `429 channel_busy`, normal lag. |
| [hub-restore](runbooks/hub-restore.md) | PITR restore, `admin rewind`, `admin node reload`, `admin verify`. |
| [hub-failover](runbooks/hub-failover.md) | Promote the standby and re-point the hubs. |
| [spoke-replacement](runbooks/spoke-replacement.md) | Reload a restored spoke, rotate its token, retire the old node. |
| [node-lifecycle](runbooks/node-lifecycle.md) | Node states and transitions, pause/resume/reload/decommission, purge safety and delivery-gap recovery. |
| [alerts](runbooks/alerts.md) | Every alert with its expression, threshold and first checks. |
| [console](runbooks/console.md) | Listener, first-run login, password reset, TLS proxy placement. |
| [tls](runbooks/tls.md) | Certificates, rotation, `doctor` TLS checks, error strings. |
| [doctor](runbooks/doctor.md) | Read-only preflight checks. |
| [limits](runbooks/limits.md) | Measured limits and what happens when you exceed them. |
| [postgres-versions](runbooks/postgres-versions.md) | Test results on PostgreSQL 14, 16, 17 and 18. |
| [upgrade](runbooks/upgrade.md) | Upgrade and rollback order. |
| [soak](runbooks/soak.md), [fuzzing](runbooks/fuzzing.md), [demo-fleet](runbooks/demo-fleet.md) | Long-running tests, fuzz targets and the local demo. |

## Deployment

- [`deploy/`](../deploy/): Compose stack, sample configs, `sync.yaml`, HAProxy, toxiproxy, seed schemas, observability, systemd units.
- [`Dockerfile`](../Dockerfile): static distroless image running as `nonroot`.
- [`release.yml`](../.github/workflows/release.yml): tag-triggered release (static binaries, checksums, multi-arch GHCR image).
