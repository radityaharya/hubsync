# Sync configuration workflow

## Purpose

Manage channels, tables and routes safely from the single `sync.yaml` file kept in git: edit in git, validate and diff with `hubsync admin plan -f sync.yaml`, apply in one transaction with `hubsync admin apply -f sync.yaml`, review the risk table and `--confirm`, and run the backfill commands that new store-targeting routes require.

## Preconditions

- `sync.yaml` version 1 lives in git; `deploy/sync.yaml` is the Compose example to copy from. The hub database is the runtime source of truth and distributes configuration to agents (spec section 6).
- You can run the hub's `hubsync admin` CLI against the hub database and read its `hs_channel`, `hs_table`, `hs_route`, `hs_meta` rows.
- The YAML follows the schema rules: unknown fields are rejected; routes list `tables` and explicit `flows` (`store->hub`, `hub->store`, `store->store`); the `from`/`to` list shorthand is not accepted; `store->store` means hub relay and requires `store->hub`; filters are allowed only on flows into stores (spec section 6).
- Tables follow the rules of spec section 3: primary key present, one channel per table, foreign keys between synced tables stay inside one channel, statement-mode keys immutable, filter columns immutable after insert; LWW routes use `updated_at`/`updated_by` and soft delete.
- Apply runs on the hub. `admin plan` performs DB-backed checks (PK, FK inside one channel, statement-mode key immutability, filter `EXPLAIN`, LWW columns, `owner_key` column existence/NOT NULL/primary-key membership) and diffs against `hs_channel`, `hs_table`, `hs_route` (spec sections 6, 13; TASKS M2). It also reports hub ownership checks (`write_privilege` and `owner_not_hubsync`) as plan warnings; `hubsync admin ownership check` remains available for spoke databases and explicit `--role` lists.
- Table warnings: besides its errors, `admin plan` (and `admin capture install`) print one line per finding on stderr for UNLOGGED tables, tables with inheritance children or that inherit, and primary-key columns whose text form differs between nodes (`timestamp`, `timestamptz`, `float4`, `float8`, `json`, `money`, and domains over them). They never reject and do not change the exit code; pass `--strict` to exit 1 on any warning (for `capture install`, before anything is installed). See [`integration.md`](../integration.md) section 1.

## Status

Status: `hubsync admin plan -f` — implemented; `hubsync admin apply -f` (with `--confirm` for confirm-risk changes) — implemented; `hubsync admin backfill` — implemented; `hubsync admin capture install` — implemented; `hubsync admin capture verify` — implemented; `hubsync admin verify` — implemented. `admin apply` fills `hs_table.pk_cols` from the database catalog primary key (index order) on insert and update, and `admin plan` prints a `none`-risk informational `pk_cols` change when the stored value differs from the catalog, so capture install/reconcile and `admin backfill` work after a fresh apply. `admin plan` also blocks a channel remove while the hub has an undelivered backlog for it (an open `hs_batch` or a committed `hs_txn` not yet acked by every counted store peer). `NOT YET`: the drained table-channel move procedure (the risk table still marks a table channel change as blocked and `apply` refuses it even with `--confirm`).

## Steps

1. Edit `sync.yaml` in git on a branch. Keep `version: 1`; declare `channels` (priority, optional `reserved_workers`, `max_rows`, `max_bytes`), `tables` (`channel`, `capture`, optional `owner_key`), and `routes` (`tables`, `flows`, optional `filter`, `lww`). `owner_key` names a NOT NULL primary-key column whose value must equal the pushing node's `hs_node.owner_id` (default `node_id`). The example in `deploy/sync.yaml` uses priorities 10/20/30/90 and statement capture for `public.stocktake_line` and `public.stock_adjustment` (spec sections 6, 14).

2. Validate, check database constraints and review the diff on the hub:

   ```sh
   hubsync admin plan -f sync.yaml
   ```

   `plan` rejects unknown fields, invalid FK/channel layouts, outgoing foreign-key actions that rewrite a statement-mode table's primary-key columns (`ON UPDATE CASCADE`/`SET NULL`/`SET DEFAULT`, `ON DELETE SET NULL`/`SET DEFAULT`; respecting `ON DELETE` column lists), bad filter expressions (it rejects `;`, `--`, `/*` and expressions failing `EXPLAIN` against the generated query; it is not a sandbox), a table whose `hub->store` and `store->store` route filters differ (they must be identical so a store load matches live routing), and invalid `owner_key` columns (missing, nullable or not part of the primary key), and warns on statement-mode primary-key immutability, secondary unique constraints or unique indexes (including partial unique indexes) and exclusion constraints, missing indexes, missing routes and hub ownership privilege/owner mismatches. It prints the `hubsync admin backfill --table T --node N` command for every route that needs one (spec section 6).

3. Classify every change against the risk table (spec section 6). `apply` refuses to run while any `blocked` change is present, even with `--confirm`:

   | Change | Risk |
   | --- | --- |
   | Channel add, table add, route add with flows into the hub only, channel priority and size changes | none |
   | Route add or enable that targets stores; route filter change; route remove or disable; route `lww` change | confirm (`--confirm`) |
   | Table capture mode change; table remove; channel disable | confirm (`--confirm`) |
   | Table channel change | blocked; the drained channel-move procedure is NOT YET implemented, and `apply` refuses this even with `--confirm` |
   | Channel remove | blocked while a table in the desired file still uses it, or while the hub has an undelivered backlog for it (an open `hs_batch` or a committed `hs_txn` not yet acked by every counted store peer); otherwise confirm (`--confirm`) |

4. Apply on the hub. `apply` is declarative: an object absent from the file is removed; it writes the changes in one transaction and bumps `hs_meta.config_version` by one when there is at least one change (a no-op apply prints `no changes` and leaves it unchanged; node registration does not bump it). For any `confirm`-risk change, pass `--confirm` explicitly:

   ```sh
   hubsync admin apply -f sync.yaml
   hubsync admin apply -f sync.yaml --confirm
   ```

   Use the plain command when the plan shows only `none`-risk changes; use `--confirm` only after reviewing confirm-risk changes (spec section 6). Before removing a channel, let its backlog drain: `plan` blocks the remove while the hub has an open `hs_batch` (`ready`, `sent` or `failed`) for a counted store peer or a committed `hs_txn` above the `acked_no` of a store peer that still holds the purge floor (active stores, plus `disabled`/`blocked` stores seen within `max_outbox_age`; `needs_load`/`loading` stores take a load snapshot). Rows already acked by every counted peer do not block even if retained history is not purged yet. The check only sees the hub's sending side; for a channel carrying `store->hub` routes, also confirm each spoke's local `hs_outbox`/`hs_cursor` (`peer = 'hub'`) is drained before removing it, because that backlog lives on the spokes and is not visible to `admin plan`. Drain and remove the channel while it is still enabled: agents only pull enabled channels (`hs_channel.enabled`), so disabling it first stops the drain while the backlog still blocks removal; do not disable a channel you intend to remove.

5. Run the backfill commands that `plan` printed for routes added or enabled that target stores. Existing rows are not sent by an apply alone; `admin plan` flags the need and `apply` requires `--confirm` (spec section 6). For example:

   ```sh
   hubsync admin backfill --table public.product --node store-017
   ```

   `admin backfill` re-emits every current row of `T` from the local node as `I` rows, 5,000 rows per transaction, each registered with `hs_register`, at the table's channel priority (spec section 9). Use the exact table/node arguments printed by `plan`.

6. Let agents converge configuration. Agents send their known `config_version` in `/v1/hello` and fetch `/v1/config` when behind; they apply `hs_table` changes and enabled LWW route changes by installing or removing capture and touch triggers through the same code as `hubsync admin capture install` (spec section 6). The hub does not run the agent config loop, so after `admin apply` changes a route's `lww` (or its tables), run `hubsync admin capture install --all` on the hub as well so its capture and touch triggers match; agents reconcile their own touch triggers on the next config sync.

   Disabling or clearing `lww` removes `hs_touch` and `hs_lww_nodelete` on every node: while LWW is off, local writes are not touch-stamped and hard DELETEs are ordinary deletes (captured as `D`). Re-enabling LWW installs the triggers again; rows written while it was off keep their existing `updated_at`/`updated_by`, so run `hubsync admin backfill --table T` for rows that need to propagate, and expect those stale versions to be compared as-is (a row can lose to a newer version and appear in `hs_conflict_log`).

   `admin capture install --all` also removes stale `hs_touch`/`hs_lww_nodelete` triggers from tables that no longer have an enabled LWW route. A disabled route stops sending immediately; rows already in the outbox for it are skipped, not queued. Verify capture on every node after changes:

   ```sh
   hubsync admin capture verify
   ```

7. For a table channel change, `admin plan` classifies the change as **blocked** and `admin apply` refuses it even with `--confirm`: the drained channel-move procedure is not implemented (spec section 6). The intended behavior pauses capture for the table, waits until both channels are fully acked by every active peer, then switches; do not move the table by editing `hs_table` by hand.

## Verification

- On the hub, confirm the applied configuration and config version:

  ```sql
  SELECT key, value FROM hs_meta WHERE key = 'config_version';
  SELECT channel, priority, max_rows, max_bytes, reserved_workers, enabled
  FROM hs_channel ORDER BY priority;
  SELECT table_name, channel, capture_mode, pk_cols, owner_key
  FROM hs_table ORDER BY table_name;
  SELECT route_id, table_name, from_group, to_group, filter_expr, lww, enabled
  FROM hs_route ORDER BY route_id;
  ```

- On every node, `hubsync admin capture verify` exits 0 (triggers, capture mode and key columns match `hs_table` and the catalog; non-zero on drift; spec section 4).

- Watch backfill and configuration rollout through metrics (spec section 10): `hubsync_peer_backlog_rows{peer,channel}` and `hubsync_peer_lag_seconds{peer,channel}` (hub-to-store outbox) may rise during backfill and then drain; `hubsync_peer_reported_lag_seconds{peer,channel}` (store-to-hub, reported by the spoke) rises while a spoke pushes backfilled rows and then drains; `hubsync_outbox_rows{channel}` reflects the emitted rows; `hubsync_batches_total{channel,direction,result}` shows applied batches; `hubsync_rows_applied_total{channel,table,path}` advances on the receiver; `hubsync_default_partition_rows` stays 0.

- Compare hub and spoke rows with `hubsync admin verify --table T --node N --hub-dsn HUB_DSN --node-dsn NODE_DSN` (or set `HUBSYNC_VERIFY_HUB_DSN` / `HUBSYNC_VERIFY_NODE_DSN`) after backfill completes. Repeat `--table` for more tables; optional flags are `--ranges`, `--where` and `--json`. Exit codes: 0 all equal, 3 differences found, 1 error.

- Agents report the new `config_version` in `/v1/hello`; check node last seen:

  ```sql
  SELECT node_id, status, schema_version, last_seen
  FROM hs_node ORDER BY node_id;
  ```

## Rollback and failure modes

- **`plan` rejects the file:** unknown field, invalid flow shorthand (`from`/`to`), `store->store` without `store->hub`, FK crossing channels, filter hitting immutable column rules, forbidden filter tokens, an `EXPLAIN` failure, differing `hub->store` and `store->store` filters on one table, or an `owner_key` column that is missing, nullable or not part of the primary key. Fix `sync.yaml` in git and re-run `plan` (spec section 6).
- **`apply` refuses because of a blocked change:** a channel remove while a table uses it or an undelivered backlog exists, or a table channel change. For a channel remove, let the hub backlog drain (open `hs_batch` rows acked/retried/skipped and `hs_txn` acked by every counted store peer; inspect `SELECT peer, channel, status FROM hs_batch WHERE channel = 'CHANNEL' AND status <> 'acked'` and `hs_cursor` against `hs_txn`), and on spokes check the local `hs_outbox`/`hs_cursor` for `store->hub` routes; then re-run `plan`. Do not bypass with `--confirm` (spec section 6).
- **Rolling back a config change:** revert the commit in git and run `plan` then `apply` with the previous file. Because apply is declarative, absent objects are removed; re-adding a route later does not resend existing rows unless the printed `admin backfill` is run (spec section 6).
- **Route added but existing rows missing on a store:** run the backfill printed by `plan`: `hubsync admin backfill --table T --node N` (spec sections 6, 9).
- **Statement-mode trigger drift after a table change:** `capture verify` exits non-zero; regenerate with `hubsync admin capture install --table T` on that node (spec section 10). A `capture_mode` change is installed on every node by the agent config reconciler (or `capture install --all` on the hub); install replaces the previous mode's triggers rather than leaving both sets active.
- **Orphan capture triggers after a table is removed from sync.yaml:** removing the table from `hs_table` does not drop its triggers or generated functions. Agents reconcile their own tables, but a node that still has the relation leaves orphan objects that `capture verify` and `doctor` report as `orphan_trigger`. Run `hubsync admin capture remove --table T` on that node while the relation exists; it removes all capture trigger names, generated statement-mode functions and touch triggers even without an `hs_table` row. A missing relation is an error, and an existing table with nothing installed is a successful no-op (spec section 4).
- **Filter changes:** filter columns must be immutable after insert; an update that moves a row between targets is not detected. Review filters as trusted administrator actions; `plan` is not a sandbox (spec section 6).
- **Config is on the hub, not the process YAML:** channels, tables and routes live in the hub database written from `sync.yaml`, not in the process config file (spec section 10).
