# Hubsync documentation

Index of the contract, decisions, operator runbooks and deployment assets.

## Contract

- [Engineering spec](spec.md) — normative DDL (section 3), wire format (section 7), operations (section 10) and milestones.

## Runbooks

Operator procedures. Each runbook lists a `Status:` line per `hubsync` command it uses, based on what exists in the code today: `implemented` or `planned (needs M<n>)`.

| Runbook | Purpose |
| --- | --- |
| [add-a-spoke.md](runbooks/add-a-spoke.md) | Register a node, deliver its token (`0400`), configure the agent, first `/hello`, initial load and verification. |
| [schema-migration.md](runbooks/schema-migration.md) | Expand and contract migrations across hub then spokes, regenerate statement-mode triggers and run `capture verify`. |
| [blocked-channel.md](runbooks/blocked-channel.md) | Find a failed batch in `hs_batch`, read `last_error`, `admin batch retry|skip`, `dead_letter`, and who/when logging. |
| [stocktake-night.md](runbooks/stocktake-night.md) | Stocktake priority 90, reserved workers, `429 channel_busy`, staggering, backlog metrics and normal lag. |
| [hub-restore.md](runbooks/hub-restore.md) | PITR restore, `admin rewind`, `admin node reload`, harmless duplicates and `admin verify`. |
| [spoke-replacement.md](runbooks/spoke-replacement.md) | Restored spoke reload, token rotation with `token_grace`, and decommissioning an old node. |
| [sync-config.md](runbooks/sync-config.md) | The `sync.yaml` git workflow: `admin plan -f`, `admin apply -f`, risk table, `--confirm`, backfill after enabling routes. |
| [alerts.md](runbooks/alerts.md) | Every alert in spec section 10 with metric expression, threshold and first three checks. |

## Deployment and development

- [deploy/](../deploy/) — Compose stack, hub/agent configs (`config/`), `sync.yaml` example, dev secrets note, HAProxy, toxiproxy, seed schemas, observability configs.
- [Makefile](../Makefile) targets: `lint`, `test`, `itest PKG=...`, `smoke`, `sim SEEDS=...`, `bench`, `soak`, `build`, `image`, `migrate-up`, `up`, `down`, `logs`, `psql`, `reset`, `cover`, `ci`.
- [AGENTS.md](../AGENTS.md) — repository conventions and process rules.
- [Root README](../README.md) — quick start.
