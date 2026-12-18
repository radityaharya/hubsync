# Schema migration (expand and contract)

Upgrading the hubsync binaries themselves (hub, agents, rollback) is covered in [upgrade.md](upgrade.md).

## Purpose

Roll out an application schema change across the hub and all spokes without losing batches: expand first (backward compatible), roll out the hub then spokes, regenerate statement-mode capture triggers, verify capture, and contract only when every node and live outbox partition is clear.

## Preconditions

- Read spec section 10 "Schema migrations (expand and contract)" and section 3 "Rules for application tables".
- The migration follows expand/contract: new columns are nullable or have a `DEFAULT`; never rename or drop a column in the release that stops using it; synced tables keep primary keys; statement-mode tables have immutable primary keys.
- You have access to each hub and spoke database with the `hubsync` role and can restart hub/agent processes as needed.
- You know which tables are in statement capture mode (`hs_table.capture_mode = 'statement'`).

## Status

Status: `hubsync admin migrate up|down|status` — implemented; `hubsync admin capture install --table T` — implemented; `hubsync admin capture verify` — implemented (`--table` is not a verify flag; verify compares all `hs_table` rows on the node, exit 0 on success and non-zero on drift).

## Steps

1. Apply the **expand** DDL on the hub first using your schema migration tooling: add nullable columns or columns with a `DEFAULT`; do not rename or drop the replaced column yet (spec section 10, step 1). For Hubsync's own embedded migrations, run the binary's migration command on the hub database and record the version:

   ```sh
   hubsync admin migrate status
   hubsync admin migrate up
   ```

2. Roll out the new **hub** binaries (`hubsync hub`), then confirm hub readiness. The hub reports its `schema_version` in `/v1/hello`; `hs_meta.schema_version` is set to the goose schema version after migrations run (spec section 10, step 6):

   ```sql
   SELECT key, value FROM hs_meta WHERE key = 'schema_version';
   ```

   The hub must be rolled out first, also for the optional `telemetry` field added to `POST /v1/hello` (D-027): the hub decodes `/v1/hello` JSON strictly and an older hub rejects the unknown `telemetry` field, so new agents must not run before the hub is upgraded. The hub creates and overwrites `hs_meta` key `telemetry:<node_id>` from `/v1/hello`; this needs no migration and no new table.

3. Roll out to spokes, one or more at a time: apply the same **expand** DDL on each spoke database, then roll the new `hubsync agent` process. Until a spoke has the new column, a hub batch containing it is held by that spoke with `schema_mismatch` and retried; nothing is lost (spec sections 7, 10, step 2). Spoke batches without the new column apply to the newer hub schema and the column takes its default (step 3). Watch held batches on the sending side:

   ```sql
   SELECT batch_id, peer, channel, from_no, to_no, status, attempts, last_error, created_at
   FROM hs_batch
   WHERE status <> 'acked' AND last_error IS NOT NULL
   ORDER BY created_at;
   ```

4. After the migration, on **every node** that has statement-mode tables, regenerate the generated capture functions and triggers, because they name columns. Run once per statement-mode table (spec sections 4, 10, step 5):

   ```sh
   hubsync admin capture install --table public.stocktake_line
   hubsync admin capture install --table public.stock_adjustment
   ```

   `admin capture install` reads the table's `hs_table` row, checks that the primary key in `pg_index` matches `pk_cols`, and is idempotent.

4a. **After upgrading to the release with migration `00006` (D-028 item 5, canonical table names), re-run capture install on every node once**, hub and spokes:

   ```sh
   hubsync admin migrate up        # hub and agent also do this at start; 00006 replaces hs_capture_row
   hubsync admin capture install --all
   ```

   Before this release capture wrote `hs_outbox.table_name` as `format('%I.%I', schema, relname)`, which quotes reserved words, upper case, spaces and non-ASCII characters (`app."order"`), while `hs_table`, `sync.yaml` and apply use the unquoted `app.order`; a batch for such a table was rejected as an unregistered table. The one canonical spelling is now `<schema>.<relname>` with no quoting. Migration `00006` replaces `hs_capture_row`, so row-mode triggers are fixed as soon as the node is migrated. **Statement-mode functions are generated per table and embed the table name, so they stay on the old spelling until `admin capture install --all` rewrites them**; `capture verify` does not compare function bodies and will not tell you. `install --all` is idempotent and prints one `rewrote capture: <table>` line per table plus a total. Tables whose names needed no quoting (`public.sale`) were never affected. Statement-mode functions of tables outside schema `public` are now named `hs_cap_<schema>.<table>_<suffix>` (they used to collide with a same-named table in another schema); `install --all` creates the new functions and re-points the triggers; the previously generated `hs_cap_<table>_*` functions of such tables are left behind unused (drop them by hand once no trigger references them). **Rows already in a node's `hs_outbox` under the old quoted spelling (for example `app."order"`) are not rewritten**: the hub rejects them as an unregistered table. Drain the outbox before upgrading a node that has such tables, or check `SELECT DISTINCT table_name FROM hs_outbox WHERE table_name LIKE '%"%'` after the upgrade and fix them by hand (for example `UPDATE hs_outbox SET table_name = ...` on rows not yet pushed); no tool rewrites them.A schema or table name containing a dot or a double quote is rejected by `admin plan`/`apply`, `capture install` and the capture generator with an error naming the table (rename the table).

4b. **After upgrading to the release with migration `00012` (`hs_txn.byte_count`), re-run `capture install --all` on every node with statement-mode tables.** The migration, backfill and relay update row-mode and hub-side paths immediately, but statement-mode trigger functions are generated per table: functions from an older binary still call the 2-argument `hs_register` and record 0 bytes until regenerated. Until then `max_rows` still bounds those batches and `max_bytes` does not see their bytes; the upgrade runbook's `capture install --all` step covers this.

4c. **After upgrading to the release with migration `00013` (delete row_data fidelity), re-run `capture install --all` on every node with statement-mode tables.** Migration `00013` replaces `hs_capture_row`, so row-mode DELETE and the delete half of a key-changing UPDATE get the value-fidelity marker and inline replacements immediately. Statement-mode delete functions are generated per table and keep writing plain `to_jsonb` of the old row until regenerated; route filters and other consumers over deleted rows can see lossy float `-0`, XML declaration and scalar `jsonb` JSON-null values until then. The upgrade runbook's `capture install --all` step covers this.

5. On **every node**, verify installed triggers, capture mode and key columns against `hs_table` and the catalog. `capture verify` exits non-zero on drift in triggers, mode, key columns or relation kind. It does not compare generated function bodies, so regenerate statement-mode triggers with `capture install` yourself (spec sections 4, 10, step 5):

   ```sh
   hubsync admin capture verify
   ```

6. Wait for rollout to finish before contracting. Drop the old column only after **every node** runs the new code and **no live outbox partition mentions the column** (spec section 10, step 4). Check live outbox rows across partitions:

   ```sql
   SELECT DISTINCT tableoid::regclass AS partition
   FROM hs_outbox
   WHERE row_data ? 'old_column_name';
   ```

   Also confirm there are no unacked or failed batches referencing the old layout:

   ```sql
   SELECT batch_id, peer, channel, status, attempts, last_error
   FROM hs_batch
   WHERE status IN ('ready', 'sent', 'failed')
   ORDER BY created_at;
   ```

7. Apply the **contract** DDL (drop the old column) on the hub first, then on each spoke after its rollout, and re-run `hubsync admin capture install --table T` and `hubsync admin capture verify` on any statement-mode table affected by the drop.

## Verification

- `hubsync admin capture verify` exits 0 on the hub and every spoke (spec section 4).
- Schema versions agree across nodes (hub reports its version in `/v1/hello`; check each node):

  ```sql
  SELECT key, value FROM hs_meta WHERE key = 'schema_version';
  SELECT node_id, node_group, status, schema_version, last_seen
  FROM hs_node ORDER BY node_id;
  ```

- Held batches clear and no new `schema_mismatch` persists:

  ```sql
  SELECT batch_id, peer, channel, status, attempts, last_error
  FROM hs_batch WHERE status IN ('sent', 'failed') ORDER BY created_at;
  ```

- Metrics (spec section 10): `hubsync_peer_lag_seconds{peer,channel}` (hub-to-store outbox) and `hubsync_peer_reported_lag_seconds{peer,channel}` (store-to-hub, reported by the spoke) return to expected levels; `hubsync_peer_backlog_rows{peer,channel}` drains; `hubsync_batches_total{channel,direction,result}` shows no sustained `failed`; `hubsync_apply_duration_seconds{channel}` stays normal; `hubsync_default_partition_rows` remains 0.

- Confirm statement-mode tables are still in `statement` mode with the expected channel:

  ```sql
  SELECT table_name, channel, capture_mode, pk_cols FROM hs_table ORDER BY table_name;
  ```

## Rollback and failure modes

- **`capture verify` non-zero after a migration:** the trigger set, mode or key columns drifted; fix them with `hubsync admin capture install --table T` on that node. Verify does not detect stale function bodies: after any statement-mode migration, and after upgrading hubsync, re-run `capture install` anyway (spec section 10, step 5).
- **Spoke holds batches with `schema_mismatch`:** the batch is held and retried, never dropped or partially applied. Roll the spoke to the new schema/code; do not skip the batch (spec sections 7, 10).
- **Bad expand migration:** fix forward with another backward-compatible expand migration; do not drop or rename a column in the same release (spec section 10, step 1).
- **Premature contract:** if an old column was dropped while a live outbox partition still mentions it, stop contract rollout, restore the column as nullable/default in an expand migration, and escalate rather than editing outbox partitions or batches.
- **Do not** delete `hs_batch`, `hs_applied_batch` or partition rows by hand; use Hubsync commands and the janitor (spec sections 8, 10).
