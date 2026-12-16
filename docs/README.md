# Hubsync documentation

Index of the contract, decisions, operator runbooks and deployment assets.

## Contract

- [Engineering spec](spec.md) — normative DDL (section 3), wire format (section 7), operations (section 10) and milestones.
- [CLI reference](cli.md) — generated from the binary's `--help` output by `scripts/gen-cli-docs.sh`; `make docs-check` fails if it is stale.
- [Changelog](../CHANGELOG.md) — unreleased history grouped by milestone and open known limitations.

Admin commands named by the spec that are not on this branch yet: `hubsync admin node token rotate` and `hubsync admin security check` — planned (M4-security).

## Runbooks

Operator procedures. Each runbook lists a `Status:` line per `hubsync` command it uses, based on what exists in the code on this branch: `implemented`, `NOT YET`, or `planned (<milestone/security>)`.

| Runbook | Purpose |
| --- | --- |
| [add-a-spoke.md](runbooks/add-a-spoke.md) | Register a node, deliver its token (`0400`), configure the agent, first `/hello`, initial load and verification. |
| [schema-migration.md](runbooks/schema-migration.md) | Expand and contract migrations across hub then spokes, regenerate statement-mode triggers and run `capture verify`. |
| [blocked-channel.md](runbooks/blocked-channel.md) | Find a failed batch in `hs_batch`, read `last_error`, `admin batch retry|skip`, `dead_letter`, and who/when logging. |
| [stocktake-night.md](runbooks/stocktake-night.md) | Stocktake priority 90, reserved workers, `429 channel_busy`, staggering, backlog metrics and normal lag. |
| [hub-restore.md](runbooks/hub-restore.md) | PITR restore, `admin rewind`, `admin node reload`, harmless duplicates and `admin verify`. |
| [hub-failover.md](runbooks/hub-failover.md) | Kill the primary, promote the standby, re-point and restart the stateless hubs, agents recover unchanged, post-failover checks. |
| [spoke-replacement.md](runbooks/spoke-replacement.md) | Restored spoke reload, token rotation with `token_grace`, and decommissioning an old node. |
| [sync-config.md](runbooks/sync-config.md) | The `sync.yaml` git workflow: `admin plan -f`, `admin apply -f`, risk table, `--confirm`, backfill after enabling routes. |
| [alerts.md](runbooks/alerts.md) | Every alert in spec section 10 with metric expression, threshold and first three checks. |

## Deployment and development

- [deploy/](../deploy/) — Compose stack, hub/agent configs (`config/`), `sync.yaml` example, dev secrets note, HAProxy, toxiproxy, seed schemas, observability configs.
- [Makefile](../Makefile) targets: `lint`, `test`, `itest PKG=...`, `itest-shared PKG=...`, `smoke`, `sim SEEDS=...`, `sim-db SEEDS=...`, `bench`, `soak`, `build`, `release`, `version`, `docs-check`, `image`, `migrate-up`, `up`, `down`, `logs`, `psql`, `reset`, `cover`, `ci`.
- [AGENTS.md](../AGENTS.md) — repository conventions and process rules.
- [Root README](../README.md) — overview, architecture, quick start, configuration and metrics reference.
- [.github/workflows/release.yml](../.github/workflows/release.yml) — tag-triggered release workflow (static binaries, GitHub release, multi-arch GHCR image).
