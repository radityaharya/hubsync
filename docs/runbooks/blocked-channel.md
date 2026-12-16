# Blocked channel

## Purpose

Diagnose a channel that has stopped on a failed batch: find the batch in `hs_batch`, read `last_error`, choose `admin batch retry` or `admin batch skip`, and understand the `dead_letter` alternative. Other channels keep flowing while one peer/channel is blocked.

## Preconditions

- An alert or operator reports a failed batch or a blocked peer channel (spec sections 8, 10).
- You can query the sending side's database: a spoke for store-to-hub batches, the hub for hub-to-store and relayed batches. `hs_batch` and `hs_cursor` live on the sending side (spec section 3).
- You can read hub/agent structured logs (fields `node_id`, `peer`, `batch_id`, `table`; never row contents; spec section 11).
- You know the hub's `on_row_error` setting (`block` default, or `dead_letter`; spec section 10).

## Status

Status: `hubsync admin batch list` — implemented (`--status`, `--peer`, `--channel`, `--limit`); `hubsync admin batch retry` — implemented (`--by`); `hubsync admin batch skip` — implemented (`--confirm` required: without it the command prints a preview and exits 2 without changing anything; `--by` optional); `hubsync admin deadletter list` and `hubsync admin deadletter show` — implemented (`show --rows` prints stored row JSON and a warning); `hubsync admin verify` — implemented. `NOT YET`: the apply-side `hub.on_row_error: dead_letter` path (the config key, dead-letter storage model and admin commands exist, but apply does not yet bisect and dead-letter failing transactions); `NOT YET`: reporting a poison hub-to-spoke batch with `POST /v1/ack` `result: "failed"` (D-023, docs-only on this branch).

## Steps

1. On the sending side, find the failed batch with the admin CLI (newest first; `--limit` defaults to 50):

   ```sh
   hubsync admin batch list --status failed
   hubsync admin batch list --peer store-017 --channel trading --status failed
   ```

   The equivalent SQL is:

   ```sql
   SELECT batch_id, peer, channel, from_no, to_no, txn_count, row_count,
          status, attempts, last_error, created_at, acked_at
   FROM hs_batch
   WHERE status = 'failed'
   ORDER BY created_at;
   ```

   Also check the peer's status on the hub:

   ```sql
   SELECT node_id, node_group, status, last_seen
   FROM hs_node ORDER BY node_id;
   ```

2. Read `last_error` and classify it against the error envelope (spec section 7):

   - `bad_batch` (400): malformed body, content count or range mismatch. Do not retry blindly; investigate before clearing.
   - `schema_mismatch` (409): the receiver lacks a column in the payload. The batch is held and retried, never dropped; roll the schema (runbook `schema-migration.md`), then retry.
   - `apply_failed` (422): apply failed after the in-transaction sequential fallback. Counts an attempt; at `max_attempts` (default 10) the batch becomes `failed` and the peer `blocked` for that channel.
   - `too_large` (413): body over 1 GiB uncompressed; cannot happen within `max_txn_rows`; alert and investigate.
   - `channel_busy` (429) is admission control backpressure, not a failed batch; the agent waits `retry_after_s` and data waits safely in the sending outbox.

   Note: the agent retries with backoff up to `max_attempts` before the batch becomes `failed`; other channels keep flowing (spec sections 7, 8).

3. Decide the action for the failed batch ID:

   - **Retry** after fixing the cause (schema, constraint conflict, receiver problem). `retry` clears `failed` and retries (spec section 8); `--by` records the operator (defaults to `$USER`):

     ```sh
     hubsync admin batch retry ID
     ```

   - **Skip** when the batch is poison and the data loss is accepted. `skip` requires `--confirm`: without it the command prints a preview of what would happen and exits 2 without touching the database. With `--confirm` it marks the batch `acked` and advances the cursor; skipping loses data on purpose and is logged at `WARN`. Who performed it is recorded (`--by`, default `$USER`) (spec section 8):

     ```sh
     hubsync admin batch skip ID
     hubsync admin batch skip ID --confirm
     ```

   - **Dead-letter instead of blocking** is NOT YET implemented end-to-end: the config key `hub.on_row_error: dead_letter` and the `hs_dead_letter` model/admin commands exist, but the apply path does not yet bisect a batch by transaction, write failing transactions whole to `hs_dead_letter`, and apply the rest. Do not rely on this alternative until that worker lands.

4. Inspect stored dead letters with the admin CLI (whole transactions, never single rows; do not paste `rows` contents into logs or tickets):

   ```sh
   hubsync admin deadletter list --limit 20
   hubsync admin deadletter show DEAD_LETTER_ID
   hubsync admin deadletter show DEAD_LETTER_ID --rows
   ```

   The equivalent SQL is:

   ```sql
   SELECT id, at, batch_id, commit_no, error, rows
   FROM hs_dead_letter
   WHERE batch_id = '00000000-0000-0000-0000-000000000000'
   ORDER BY id;
   ```

5. Confirm the channel is moving again: batches advance, no new `failed` row appears, and the node is no longer `blocked`. Review the WARN log entry for the skip/retry with `peer`, `batch_id`, `table` and operator identity/timestamp.

## Verification

- On the sending side:

  ```sql
  SELECT batch_id, peer, channel, status, attempts, last_error, acked_at
  FROM hs_batch
  WHERE peer = 'store-017' AND channel = 'trading'
  ORDER BY created_at DESC LIMIT 5;
  SELECT peer, channel, acked_no, updated_at
  FROM hs_cursor
  WHERE peer = 'store-017' ORDER BY channel;
  ```

  Expect no `failed` row, `acked_no` advancing after a skip/retry, and `last_error` cleared or explained.

- On the hub, confirm node status and dead letters:

  ```sql
  SELECT node_id, status, last_seen FROM hs_node WHERE node_id = 'store-017';
  SELECT id, at, batch_id, commit_no, error FROM hs_dead_letter ORDER BY id DESC LIMIT 20;
  ```

- Metrics (spec section 10): `hubsync_batches_total{channel,direction,result}` stops increasing with `result="failed"`; `hubsync_peer_lag_seconds{peer,channel}` and `hubsync_peer_backlog_rows{peer,channel}` drain; `hubsync_rows_applied_total{channel,table,path}` grows for the channel; `hubsync_apply_duration_seconds{channel}` stays normal.

- After a skip, compare nodes with `hubsync admin verify --table T --node store-017 --hub-dsn HUB_DSN --node-dsn NODE_DSN` (or set `HUBSYNC_VERIFY_HUB_DSN` / `HUBSYNC_VERIFY_NODE_DSN`) to see the effect of intentional data loss. Exit codes: 0 equal, 3 differences found, 1 error. Repeat `--table` for more tables; optional flags are `--ranges`, `--where` and `--json`.

## Rollback and failure modes

- **`skip` is irreversible data loss:** the batch is acked and the cursor advances past it. Record why, who and when; confirm business acceptance. Skipping requires `--confirm` and is logged at `WARN` (spec section 8).
- **Skipping without `--confirm`:** exits 2 after printing a preview; no rows change and no batch is acked. Re-run with `--confirm` only after accepting the data loss.
- **`retry` without a fix:** the batch fails again, counts another attempt and can return to `failed`; fix the cause or choose dead-letter/skip.
- **`dead_letter`:** NOT YET wired into apply on this branch; the dead-letter storage model and `admin deadletter` inspection commands are implemented, but failing transactions are not yet bisected into `hs_dead_letter` automatically.
- **`schema_mismatch` cannot be skipped away:** the receiver holds the batch and retries; never drop columns from the payload (spec sections 7, 10).
- **Blocked node:** `403 node_blocked` stops syncing for that node and retries `/hello` every 5 minutes; check `hs_node.status` and escalate rather than editing `hs_node` by hand (spec sections 7, 10).
- **Config flag ambiguity:** the spec names `admin batch retry ID` and `admin batch skip ID` without extra flags; do not add flags not in the spec (see spec section 8).
