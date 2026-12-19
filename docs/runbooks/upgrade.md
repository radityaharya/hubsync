# Upgrade and rollback

## Purpose

Upgrade a running fleet (one hub, many agents) from one hubsync release to the next without losing or duplicating a row, know what to check between steps, and know what a rollback of the binary can and cannot do.

Everything below was observed with real processes by `test/upgrade` (run it with `make upgrade-test`, see "Rehearsal"). The "previous release" in that test is commit `29f52d198e0bd78adcbc7c0d58c1b1ed66f3803e` (merge of M2-e2e, `0f04caa` before the history was rewritten: hub, agents, load, routing, LWW; goose schema version 4, no hello telemetry). The current tree is goose schema version 17 (migrations `00005_hs_txn_started_at.sql`, `00006_capture_canonical_table_name.sql`, `00007_capture_fidelity.sql`, `00008_ownership.sql`, `00009_capture_hardening.sql`, `00010_lww_hardening.sql`, `00011_applying_inline.sql`, `00012_hs_txn_bytes.sql`, `00013_capture_delete_fidelity.sql`, `00014_partition_lock_order.sql`, `00015_purge_watermark_seed.sql`, `00016_applying_refresh_search_path.sql` and `00017_capture_search_path_hardening.sql`) and sends hello telemetry (D-027). Behaviour of other release pairs can differ; check the migrations between them (see "Rollback limits").

## Preconditions

- Read `docs/runbooks/schema-migration.md` for application schema changes; this runbook covers the hubsync release itself.
- You can stop and start the hub process and each agent process, and run `hubsync admin ...` with the `hubsync` role on the hub and on every spoke database.
- Install the new binary next to the old one (for example `/usr/local/bin/hubsync.new`) so a rollback is a rename, not a download.
- Record the starting point on the hub and on each spoke:

  ```sh
  hubsync admin migrate status --config /etc/hubsync/config.yaml
  ```

  Observed: prints one number, the highest applied goose version (`4` on the previous release).

## Order of operations

Hub first, then agents, one agent at a time (spec section 7 "Hello telemetry (D-027)" and section 10 "Schema migrations"). The new hub accepts the old hello shape; the old hub rejects the new one. The new hub also accepts `/v1/push` from `needs_load`/`loading` nodes so a reloading agent can drain pending local writes before its snapshot; an old hub rejects that drain with `409 reload_required`, so upgrade the hub first.

An old hub also does not know the `reload_skip_outbox_drain:<node>` override or the `skip_outbox_drain` directive: it never sends the directive and does not consume the key at `/v1/load/finish`. Upgrade the hub before using `--skip-outbox-drain`; on a new hub, `/v1/hello` on an `active` node clears any stale override key (and a normal `admin node reload` clears it too), so a later automatic `needs_load` does not inherit a skip-drain override left behind by an old hub.

**Behind stores may reload during the upgrade.** Migration `00015_purge_watermark_seed.sql` seeds each channel's `purge_watermark:<channel>` from the highest existing cursor for that channel (capped at the globally oldest retained commit minus one). Any store whose cursor is below that seeded baseline — including a store simply behind another store on the channel, and stale, disabled, blocked or abandoned zero cursors — is treated as behind purged history and marked `needs_load`; its next `/hello` starts a snapshot reload of its hub-to-store tables. This is safe (no changes are skipped), but the reload is a full copy of those tables and can be heavy: expect it after upgrading the hub and schedule the upgrade off-peak if many stores may be behind. Stores at the baseline, and fresh databases with no cursors, are unaffected. See spec section 5 and `docs/runbooks/node-lifecycle.md`.

### 1. Hub

1. Stop the old hub (SIGTERM; it exits 0).
2. With the new binary, check and apply the hub database migrations:

   ```sh
   hubsync admin migrate status --config /etc/hubsync/hub.yaml   # 4
   hubsync admin migrate up     --config /etc/hubsync/hub.yaml   # no output, exit 0
   hubsync admin migrate status --config /etc/hubsync/hub.yaml   # 17
   ```

   This step is optional in the sense that `hubsync hub` and `hubsync agent` both run `migrate up` themselves at start; running it first lets you see a migration failure before the hub is serving.
3. Regenerate the capture functions, re-run the idempotent `admin init` to record `hs_meta.applying_role` for the applying-role guard (doctor warns until it is set), then verify (spec section 10 step 5; `capture verify` does not compare function bodies):

   ```sh
   hubsync admin capture install --all --config /etc/hubsync/hub.yaml
   hubsync admin init                --config /etc/hubsync/hub.yaml
   hubsync admin capture verify      --config /etc/hubsync/hub.yaml
   ```
4. Start the new hub. Wait for `GET <admin_listen>/readyz` to answer 200.

Check before touching any agent:

- The old agents must keep syncing. Observed with two old agents running through the hub swap: their logs gain no `WARN` or `ERROR` line after the hub is back (while the hub is down they log `hello failed ... connection refused` with growing backoff, which is expected), `hs_node.last_seen` keeps advancing, and both sides converge with zero lost and zero duplicate rows. A store below the seeded watermark may show `needs_load` and reload its hub-to-store tables on its next hello; that is the expected upgrade-time reload described above, not data loss.
- Old agents send no telemetry: `SELECT value FROM hs_meta WHERE key = 'telemetry:store-1'` returns no row. The hub still records their version: `agent_version:store-1` = the old version string.
- `hs_batch` on the hub has no `failed` rows and drains to no `ready`/`sent` rows.
- The new hub log has no `level=ERROR` line.

### 2. Agents, one at a time

For each agent:

1. Stop the old agent (SIGTERM; it exits 0).
2. With the new binary, regenerate and verify capture on the spoke database. `capture install` first runs `migrate up` on that database, because the generated capture functions call helpers that ship with the new migrations (00007 adds `hs_fx_*`):

   ```sh
   hubsync admin capture install --all --config /etc/hubsync/agent.yaml
   hubsync admin capture verify      --config /etc/hubsync/agent.yaml
   ```
3. Start the new agent. It runs `migrate up` on its own database at start.
4. Before the next agent, check: `hs_meta` key `telemetry:<node>` exists on the hub (the first hello after start), `agent_version:<node>` shows the new version, the agent's backlog drains, and the remaining old agents are still logging no `WARN`/`ERROR`.

Application traffic on the spoke keeps writing during the swap: changes are captured by the triggers in the spoke's own database and sent when the agent is back. Observed: writers on the hub and on both spokes ran through the whole procedure; at the end hub and spokes held exactly what the writers had written (row counts and per-table digests equal) and `hubsync admin verify` exited 0 for every table and node.

### 3. Final verification

For every spoke and table, from any host that can reach both databases (exit 0 means equal, 3 differences, 1 error):

```sh
hubsync admin verify --hub-dsn "$HUB_DSN" --node-dsn "$SPOKE_DSN" --node store-1 --table public.sale --where "t.store_id = 'store-1'"
```

Also: `hs_batch` has no `failed` rows on any node, `hubsync admin migrate status` is the same on every node, and the metrics in `docs/runbooks/schema-migration.md` "Verification" are back to normal.

## What breaks

### Agent first (wrong order)

A new agent against an old hub. D-027: the old hub decodes `/v1/hello` strictly and rejects the unknown `telemetry` field. Observed, new agent, old hub:

```text
level=WARN msg="hello failed" node_id=store-1 wait=... error="hub rejected hello: it does not accept this agent's hello body; the hub is probably older than this agent, upgrade the hub first (docs/runbooks/upgrade.md)"
```

The agent retries with exponential backoff (observed waits from about 0.2 s up to several seconds, capped at 5 minutes by spec section 7) but writes this WARN at most once per minute; the repeats in between are logged at DEBUG. The hub's own answer is `400 bad_batch "invalid hello body"`, which the agent recognises and rewrites into the message above. The token and the request body are never logged. What the test asserted about this state:

- The agent process stays up and retries; it does not exit.
- It never syncs, but its data is intact: the local tables are untouched, the capture triggers keep filling the outbox (observed backlog of unacked `trading` transactions growing from 145 to 243 in four seconds), and no batch is marked `failed`.
- The other, old agents are unaffected (no `hello failed` in their logs).
- Recovery needs no manual step: upgrade the hub (section 1); the waiting agent's next hello succeeds, the backlog drains, convergence is exact and `admin verify` is clean.

If a freshly upgraded agent logs `hub rejected hello`, check which hubsync binary the hub process runs (`hubsync --version` on the hub host, and the path in its service definition) and upgrade the hub first. To go back instead, stop the agent and start the old binary: nothing needs to be undone because the old agent and the new agent read the same database. Regression test: `TestUPG3b_AgentFirstErrorNamesTheCause`.

### Hub down during the upgrade

Agents log `hello failed ... connection refused` and back off; their captured changes wait in the spoke outbox (spec section 5). When the hub is back they resume without operator action. `ERROR ... ack batch failed ... context canceled` lines in a process log at the moment of a SIGTERM are shutdown noise (a request was cut off mid-flight); the batch is re-sent or re-acked after restart and apply is idempotent.

### `hs_meta.schema_version` follows the migrations

Spec section 10 step 6: `hs_meta.schema_version` equals the goose version of the database and is reported in `/hello` and the console. `admin migrate up`, `admin migrate down`, and `hubsync hub` and `hubsync agent` at start (which run the same migrator) set it after the migrations finish, so a database initialised by the previous release (`admin init` wrote `4`) shows `17` after the first start of the new binary. The write is one idempotent `INSERT ... ON CONFLICT DO UPDATE` of the single key `schema_version`; it is a separate statement after goose, not inside a migration, so a binary rollback does not depend on it. `admin migrate status` and `hs_meta.schema_version` give the same number. If a start is interrupted between the last migration and that write, the next `migrate up` or start repairs it. You never need to re-run `admin init` to refresh it. Regression tests: `TestUPG4b_MigrateUpBumpsSchemaVersionMeta` and, in `internal/db`, `TestUPG4_MigrateKeepsSchemaVersionMeta`, `TestUPG4_InitAtV4ThenUp`.

After a binary rollback the old binary does not touch the value: a database at the newer schema keeps that number until someone runs `migrate down` with the new binary (which lowers it) or the new binary starts again.

## Rollback of the binary

Observed after a full upgrade (hub and both agents on schema 17), then every process stopped and the previous release binary started on the already migrated databases, with writers running before, during and after:

| Step | Old binary result on a schema 17 database |
| --- | --- |
| `hubsync admin migrate status` | prints `17`, exit 0 (it does not refuse a newer schema) |
| `hubsync admin migrate up` | no output, exit 0 (nothing to do) |
| `hubsync admin migrate down` | exit 1, `Error: db: migrate down: version not found`, followed by the usage text. It changes nothing: the version stays 17 and `hs_txn.started_at` is still there |
| `hubsync hub`, `hubsync agent` | start normally and sync. No `ERROR` line in the hub log; both agents kept saying hello; convergence was exact (zero lost, zero duplicate rows) and `admin verify` was clean |
| roll forward again to the new binary | works; convergence exact again |

So a binary rollback from this release pair preserves the schema and data: do not run `migrate down`, just stop the new processes and start the old ones in the order below. The reason it works is that migrations 00005 through 00017 keep what the old binary relies on: 00005 only adds `hs_txn.started_at` with a `DEFAULT`, 00012 only adds `hs_txn.byte_count` with a `DEFAULT` (an old binary never mentions them, so its inserts still succeed), 00013 only replaces `hs_capture_row` with a compatible stronger delete image, 00014 only replaces `hs_ensure_partitions` with the same signature and return value in capture lock order so the old binary's janitor can call it unchanged, 00015 only inserts `hs_meta` purge-watermark keys (binaries before the purge-watermark feature ignore them; releases that read them may mark peers below a seeded high-water mark `needs_load`, which is safe), 00016 only hardens the existing `hs_applying_refresh` and `hs_meta_applying_role_changed` definitions with a fixed search path and qualified public objects without changing their signatures or behaviour, and 00017 only hardens the shared capture/touch/commit/fidelity helper definitions with a fixed search path and schema-qualified public objects (and regenerates `hs_applying()` with qualified builtins/operator) without changing their signatures or behaviour; the other later migrations replace capture/apply helper functions and triggers or add nullable/defaulted columns and constraints without changing the columns and constraints the old binary reads and writes. Old binary statement-mode capture still calls the kept 2-argument `hs_register`; those transactions record `byte_count = 0` until the new binary's `capture install --all` regenerates the functions. The old agent also kept running with capture functions that the new binary regenerated (`capture install --all`); they are compatible. Rows captured while the new binary ran carry a real `started_at`; rows captured by the old binary get the insert time, which is the same value.

**Roll-forward watermark caveat.** The rehearsal's old binary predates purge-watermark tracking: its janitor purges without updating `hs_meta.purge_watermark:*`, while the sentinel seeded by 00015 stays present. If that janitor purges any partition during the rollback window, rolling forward to the new binary leaves stale under-reporting watermarks, and gaps created during the rollback are never detected. Keep the rollback window free of partition purges, or before resuming incremental delivery on roll-forward clear the sentinel and channel keys (`DELETE FROM hs_meta WHERE key = 'purge_watermark' OR key LIKE 'purge_watermark:%';`) so gap detection falls back to the conservative retained-history check, or reload affected store peers (`hubsync admin node reload --node N`). The fallback can force a safe reload instead of silently skipping; the next janitor purge records exact watermarks again. Rolling back to a release whose janitor does maintain purge watermarks does not need this step.

Order for a rollback: stop agents, stop the hub, start the old hub, start the old agents (the same hub-first rule as the upgrade: the old hub must not meet new agents).

### Rollback limits

- 00006 replaces the `hs_capture_row` function so it writes unquoted `schema.relname`. For tables whose names need no quoting the old binary behaves the same. For a table with a reserved word, mixed case or a space in its name, an old binary registered the quoted spelling, so rolling the binary back after upgrading leaves captured rows with a spelling the old hub does not recognise: restore from backup instead of swapping the binary for such schemas. After upgrading, re-run `hubsync admin capture install --all` (see the schema migration runbook).
- The rehearsal covers the whole 4 to current step (the test derives the current version from `migrations/`); it does not prove rollback for the name-quoting case above. Before relying on a rollback for another release pair, read every migration in between: it is rollback-safe only if it is an expand step (new nullable column or column with a `DEFAULT`, new table or index). A migration that drops or renames a column, adds a `NOT NULL` column without a default, or changes a constraint makes the old binary fail or misbehave, and then the way back is a restore from backup (`docs/runbooks/hub-restore.md`), not a binary swap.
- Never run the new binary's `admin migrate down` to prepare a rollback: it executes the `Down` section, which for migration 00005 is `ALTER TABLE hs_txn DROP COLUMN started_at` and discards the data in it.
- Migration `00012_hs_txn_bytes.sql` Down drops `hs_txn.byte_count` but keeps a 3-argument `hs_register(text,bigint,bigint)` compatibility wrapper that ignores `p_bytes` and calls the 2-argument function, so statement-mode capture functions generated by the newer binary keep working after migrating down to 00011 without `capture install --all`. Migrating back up uses `CREATE OR REPLACE FUNCTION` to restore the byte-counting version; rolling all the way down to 00003 drops both signatures.
- Migration `00014_partition_lock_order.sql` Down restores migration 00002's original `hs_ensure_partitions` table order (`hs_txn` then `hs_outbox`), which reintroduces the partition-creation deadlock with capture; matching Up uses `CREATE OR REPLACE FUNCTION` with no data change.
- Migration `00015_purge_watermark_seed.sql` Down is a no-op and keeps the `purge_watermark` keys: binaries before the purge-watermark feature ignore them, while releases that read them may flag peers below a seeded high-water baseline as `needs_load` (the safe direction); deleting them could also remove exact watermarks recorded later. The seeded baseline is the highest cursor for the channel, capped at global oldest retained minus one, not below every cursor: stale, disabled or abandoned zero cursors below it are deliberately treated as gaps. If you roll back to a binary whose janitor does not update these keys while it purges (the schema-4 rehearsal release), inspect the rollback result before rolling forward:

  ```sql
  SELECT key, value FROM hs_meta
   WHERE key = 'purge_watermark' OR key LIKE 'purge_watermark:%'
   ORDER BY key;
  SELECT channel, min(commit_no) AS oldest_retained, max(commit_no) AS newest_retained
    FROM hs_txn WHERE commit_no IS NOT NULL GROUP BY channel ORDER BY channel;
  SELECT channel, min(acked_no) AS min_acked, max(acked_no) AS max_acked
    FROM hs_cursor GROUP BY channel ORDER BY channel;
  ```

  These rows show the stored watermarks, retained range and cursor spread, but cannot prove whether the old janitor dropped a partition. If it ran with eligible old days or you cannot rule out a purge during the rollback window, clear the sentinel and channel keys as shown above (or reload affected peers) before resuming incremental delivery; do not trust stale high-water keys in that case.
- Migration `00016_applying_refresh_search_path.sql` Down restores migration 00011's `hs_applying_refresh` and `hs_meta_applying_role_changed` definitions (unqualified names and creation-time search path); re-applying 00016 hardens them again.
- Migration `00017_capture_search_path_hardening.sql` Down restores the shared capture, touch, truncate, register, commit-ticket and fidelity helper definitions from migrations 00003, 00007, 00009, 00010, 00012, 00013 and 00016, and regenerates `hs_applying()` with the 00016 body; per-table statement-mode functions are unchanged by the migration and keep whatever generator version last installed them. Migration 00009 Down also handles the qualified `public.hs_applying()` guard in statement functions generated by the newer binary, so rolling below 00009 keeps statement capture working.
- Migration `00007_capture_fidelity.sql` Down drops `hs_fx_text`, `hs_fx_merge`, `hs_fx_col` and `hs_fx_sql`, but keeps `hs_fx_key()`, `hs_fx_has(regclass)` and `hs_fx_marker(anyelement,jsonb)` as no-op compatibility stubs (`hs_fx_has` false, `hs_fx_marker` NULL) so statement-mode trigger functions generated by newer binaries keep capturing plain `to_jsonb` rows after rolling back below 00007 until an old binary's `capture install` regenerates them. Re-applying 00007 uses `CREATE OR REPLACE FUNCTION` to restore the real helpers.
- The old binary has no knowledge of anything added after it: rows in new `hs_meta` keys (`telemetry:<node>`, `agent_version:<node>`) are ignored, not removed.
- The old hub rejects new agents (see "Agent first"). Roll back the hub only together with every agent.

## Rehearsal

```sh
HS_PG_PORT=56241 make upgrade-test        # shared Postgres container, own port
```

`test/upgrade` builds the previous release from its commit (a git worktree at `/tmp/hubsync/upgrade-old`, override with `HS_UPGRADE_OLD_DIR`) and the current tree, and starts them as real OS processes against real databases. `HS_UPGRADE_LOG_DIR=<dir>` keeps the process logs. It covers: `TestUPG1` (hub first, then agents one at a time, traffic running), `TestUPG2` (rollback of the binary and roll forward), `TestUPG3` (agent first mistake and recovery). Observed run time on the development host: 78 to 98 s for the package through `make itest-shared` (three runs), 109 s with `go test -race -v`.

## Verification

- `hubsync admin migrate status` is the same number on the hub and on every spoke, and equals the number in the new release notes.
- `hubsync admin capture verify` exits 0 on every node.
- `hubsync admin verify` exits 0 for every table and spoke.
- `SELECT node_id, status, last_seen FROM hs_node ORDER BY node_id;` shows every spoke `active` with a recent `last_seen`; `SELECT key FROM hs_meta WHERE key LIKE 'telemetry:%'` lists every upgraded spoke.
- No `failed` rows in `hs_batch` on any node.
