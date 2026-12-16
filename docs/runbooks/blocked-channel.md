# Blocked channel

## Purpose

Diagnose a channel that has stopped on a failed batch: find the batch in `hs_batch`, read `last_error`, choose `admin batch retry` or `admin batch skip`, and understand the `dead_letter` alternative. Other channels keep flowing while one peer/channel is blocked.

## Preconditions

- An alert or operator reports a failed batch or a blocked peer channel (spec sections 8, 10).
- You can query the sending side's database: a spoke for store-to-hub batches, the hub for hub-to-store and relayed batches. `hs_batch` and `hs_cursor` live on the sending side (spec section 3).
- You can read hub/agent structured logs (fields `node_id`, `peer`, `batch_id`, `table`; never row contents; spec section 11).
- You know the hub's `on_row_error` setting (`block` default, or `dead_letter`; spec section 10).

## Status

Status: `hubsync admin batch retry` — planned (needs M3); `hubsync admin batch skip` — planned (needs M3); `hubsync admin verify` — planned (needs M4).

## Steps

1. On the sending side, find the failed batch. At most one open batch exists per peer and channel (unique partial index `hs_batch_one_open`):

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

   - **Retry** after fixing the cause (schema, constraint conflict, receiver problem). `retry` clears `failed` and retries (spec section 8):

     ```sh
     hubsync admin batch retry ID
     ```

   - **Skip** when the batch is poison and the data loss is accepted. `skip` marks the batch `acked` and advances the cursor; skipping loses data on purpose and is logged at `WARN`. Who performed it is recorded (spec section 8):

     ```sh
     hubsync admin batch skip ID
     ```

   - **Dead-letter instead of blocking** when you want the failing transactions kept whole and the rest applied: set `hub.on_row_error: dead_letter` in the hub configuration (spec section 10), make sure the hub process is running with that setting, then retry the failed batch. `dead_letter` bisects the batch by transaction, writes failing transactions whole to `hs_dead_letter`, and applies the rest; a transaction is never partly applied (spec section 8).

4. If `dead_letter` was used, inspect the stored failing transactions (whole transactions, never single rows). Do not paste `rows` contents into logs or tickets:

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

- After a skip, compare nodes with `hubsync admin verify --table T --node store-017` (planned, needs M4) to see the effect of intentional data loss.

## Rollback and failure modes

- **`skip` is irreversible data loss:** the batch is acked and the cursor advances past it. Record why, who and when; confirm business acceptance. Skipping is logged at `WARN` (spec section 8).
- **`retry` without a fix:** the batch fails again, counts another attempt and can return to `failed`; fix the cause or choose dead-letter/skip.
- **`dead_letter`:** failing transactions are written whole to `hs_dead_letter`; the rest of the batch is applied. Never split or manually edit a dead-lettered transaction.
- **`schema_mismatch` cannot be skipped away:** the receiver holds the batch and retries; never drop columns from the payload (spec sections 7, 10).
- **Blocked node:** `403 node_blocked` stops syncing for that node and retries `/hello` every 5 minutes; check `hs_node.status` and escalate rather than editing `hs_node` by hand (spec sections 7, 10).
- **Config flag ambiguity:** the spec names `admin batch retry ID` and `admin batch skip ID` without extra flags; do not add flags not in the spec (see spec section 8).
