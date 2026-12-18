# Blocked channel

## Purpose

Diagnose a channel that has stopped on a failed batch: find the batch in `hs_batch`, read `last_error`, choose `admin batch retry` or `admin batch skip`, and understand the `dead_letter` alternative. Other channels keep flowing while one peer/channel is blocked.

## Preconditions

- An alert or operator reports a failed batch or a blocked peer channel (spec sections 8, 10).
- You can query the sending side's database: a spoke for store-to-hub batches, the hub for hub-to-store and relayed batches. `hs_batch` and `hs_cursor` live on the sending side (spec section 3).
- You can read hub/agent structured logs (fields `node_id`, `peer`, `batch_id`, `table`; never row contents; spec section 11).
- You know the hub's `on_row_error` setting (`block` default, or `dead_letter`; spec section 10). The hub copies it from its config file into `hs_meta` at every start (logged at INFO as `hub: on_row_error set` with `old` and `new` when the stored value changes); changing the config takes effect after a hub restart, and apply re-reads it with a cache of up to 10 s.

## Status

Status: `hubsync admin deadletter replay` and `discard` — implemented (`--by`); `hubsync admin lww purge-tombstones` — implemented (`--older-than` required, dry run unless `--confirm`); `hubsync admin batch list` — implemented (`--status`, `--peer`, `--channel`, `--limit`); `hubsync admin batch retry` — implemented (`--by`); `hubsync admin batch skip` — implemented (`--confirm` required: without it the command prints a preview and exits 2 without changing anything; `--by` optional); `hubsync admin deadletter list` and `hubsync admin deadletter show` — implemented (`show --rows` prints stored row JSON and a warning); `hubsync admin verify` — implemented; the hub-side `hub.on_row_error: dead_letter` path — implemented (D-029): at hub start the hub writes `hub.on_row_error` to `hs_meta` key `on_row_error`, and apply then bisects a failing spoke-to-hub batch by transaction (tested end to end over `/v1/push`, `cmd/hubsync/onrowerror_integration_test.go`); spokes stay on `block` unless their own config sets `agent.on_row_error`; a spoke reports a poison hub-to-spoke batch with `POST /v1/ack` `result: "failed"` (D-023; implemented in `internal/agent/pull.go` and `internal/hub/pull.go`).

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
   - `channel_busy` (429) is admission control backpressure, not a failed batch; the agent waits `retry_after_s` and data waits safely in the sending outbox. The per-store `hub.channel_backlog_limit` gate counts all committed hub `hs_txn` `row_count` on the channel above that store's `acked_no`, including relayed transactions from rows that store itself originated; other stores are not counted. If that store's pull on the channel is stuck or blocked, its backlog cannot drain and its pushes on the channel are rejected with 429 too until pulls resume.

   Note: the agent retries with backoff up to `max_attempts` before the batch becomes `failed`; other channels keep flowing (spec sections 7, 8). Once the batch is past `max_attempts`, the sending side stops re-sending it and leaves it `failed` (the agent's push reports `blocked`, the hub's pull answers `204`) until you `retry` or `skip` it.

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

   - **Dead-letter instead of blocking** (`hub.on_row_error: dead_letter` in the hub config, restart the hub). For a batch the hub receives from a spoke, a failing transaction (an `apply_failed` error such as a constraint violation) is written whole to `hs_dead_letter`, the other transactions of the batch are applied in order, and the batch is acknowledged `applied`; a transaction that depends on a dead-lettered one can fail too and is dead-lettered whole as well. The batch still blocks as in `block` mode when more than 64 transactions fail, or for `schema_mismatch`, `bad_batch` and transient database errors. Dead-lettered data is not applied: review each dead letter (step 4) and repair or re-enter the data by hand. Verify the mode with `SELECT value FROM hs_meta WHERE key = 'on_row_error';`. Spokes applying hub-to-spoke batches use `block` unless the agent config sets the optional `agent.on_row_error: dead_letter`. This runbook does not claim more than that: the tests cover a spoke-to-hub batch received on `/v1/push`, not a hub-to-spoke batch applied by an agent with `agent.on_row_error`.

4. Inspect stored dead letters with the admin CLI (whole transactions, never single rows; do not paste `rows` contents into logs or tickets):

   ```sh
   hubsync admin deadletter list --limit 20
   hubsync admin deadletter show DEAD_LETTER_ID
   hubsync admin deadletter show DEAD_LETTER_ID --rows
   ```

   After fixing the cause, re-apply a pending dead letter through the normal
   path with `hubsync admin deadletter replay DEAD_LETTER_ID --by USER` (the
   row must then appear on the receiver; if it still fails it stays pending),
   or mark it deliberately dismissed with
   `hubsync admin deadletter discard DEAD_LETTER_ID --by USER`. Both record the
   operator in `hs_dead_letter` (`status`, `resolved_at`, `resolved_by`).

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

- Metrics (spec section 10): `hubsync_batches_total{channel,direction,result}` stops increasing with `result="failed"`; `hubsync_peer_lag_seconds{peer,channel}` (hub-to-store outbox), `hubsync_peer_reported_lag_seconds{peer,channel}` (store-to-hub, reported by the spoke) and `hubsync_peer_backlog_rows{peer,channel}` drain; `hubsync_rows_applied_total{channel,table,path}` grows for the channel; `hubsync_apply_duration_seconds{channel}` stays normal.

- After a skip, compare nodes with `hubsync admin verify --table T --node store-017 --hub-dsn HUB_DSN --node-dsn NODE_DSN` (or set `HUBSYNC_VERIFY_HUB_DSN` / `HUBSYNC_VERIFY_NODE_DSN`) to see the effect of intentional data loss. Exit codes: 0 equal, 3 differences found, 1 error. Repeat `--table` for more tables; optional flags are `--ranges`, `--where` and `--json`.

## Rollback and failure modes

- **`skip` is irreversible data loss:** the batch is acked and the cursor advances past it. Record why, who and when; confirm business acceptance. Skipping requires `--confirm` and is logged at `WARN` (spec section 8).
- **Skipping without `--confirm`:** exits 2 after printing a preview; no rows change and no batch is acked. Re-run with `--confirm` only after accepting the data loss.
- **`retry` without a fix:** the batch fails again, counts another attempt and can return to `failed`; fix the cause or choose dead-letter/skip.
- **`dead_letter`:** failing transactions are removed from the data flow and stored in `hs_dead_letter`; the channel keeps moving but that data is missing on the receiver until an operator deals with it. Switching back to `block` needs a config change and a hub restart; existing dead letters stay in `hs_dead_letter`.
- **`schema_mismatch` cannot be skipped away:** the receiver holds the batch and retries; never drop columns from the payload (spec sections 7, 10).
- **Blocked node:** `403 node_blocked` stops syncing for that node and retries `/hello` every 5 minutes; check `hs_node.status` and escalate rather than editing `hs_node` by hand (spec sections 7, 10).
- **Config flag ambiguity:** the spec names `admin batch retry ID` and `admin batch skip ID` without extra flags; do not add flags not in the spec (see spec section 8).
