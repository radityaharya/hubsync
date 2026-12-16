# Alerts

## Purpose

Reference for every alert in spec section 10: the metric expression, threshold, and the first three checks to run. Metrics come from the hub admin listener `/metrics` (`hubsync_*` names in spec section 10); do not expose that listener publicly (spec section 10).

## Preconditions

- Prometheus-style scraping is configured for the hub admin listener (see `deploy/observability/prometheus.yml`; the admin listener is bound to localhost or a private interface, spec section 10).
- You can read hub metrics and query the hub's `hs_*` tables as `hubsync` or a read-only operator role.
- You know the hub configuration values in spec section 10: `channel_backlog_limit`, `max_outbox_age`, `apply_workers`, `on_row_error`.

## Status

Status: no `hubsync` admin commands are required; metric names and thresholds are the spec section 10 contract. The current binary exports its own metric names (listed with registering files in the [root README](../../README.md#metrics)); for example `hubsync_push_batches_total` / `hubsync_pull_batches_total`, `hubsync_apply_path_total` and `hubsync_push_duration_seconds` are present while spec names `hubsync_batches_total`, `hubsync_rows_applied_total` and `hubsync_apply_duration_seconds` are not. Alert on the actual binary names when scraping this branch.

## Steps

### 1. Channel lag

- **Metric expression / thresholds:** `hubsync_peer_lag_seconds{channel="trading"} > 900` for 10 minutes; `hubsync_peer_lag_seconds{channel="catalog"} > 3600`; `hubsync_peer_lag_seconds{channel="stocktake"} > 21600` (spec section 10: `trading` lag above 900 s for 10 minutes; `catalog` above 1 hour; `stocktake` above 6 hours). `hubsync_peer_lag_seconds{peer,channel}` is the age of the oldest transaction not acked by the peer.
- **First three checks:**
  1. Check the hub peer backlog and last seen: `hubsync_peer_backlog_rows{peer,channel}` and `hubsync_peer_last_seen_timestamp{peer}`.
  2. Check the sending side's cursor and open batches: `SELECT peer, channel, acked_no, updated_at FROM hs_cursor ORDER BY peer, channel;` and `SELECT batch_id, peer, channel, status, attempts, last_error FROM hs_batch WHERE status <> 'acked' ORDER BY created_at;` (on the hub for hub-to-store, on the spoke for store-to-hub; spec section 3).
  3. Check node status and logs: `SELECT node_id, node_group, status, last_seen FROM hs_node ORDER BY node_id;` and hub/agent structured logs (`node_id`, `peer`, `batch_id`, `table`; never row contents).

### 2. Peer last seen

- **Metric expression / threshold:** `time() - hubsync_peer_last_seen_timestamp{peer="store-017"} > 3600`, i.e. `hubsync_peer_last_seen_timestamp` older than 1 hour for an active spoke (spec section 10). `hubsync_peer_last_seen_timestamp{peer}` is the last successful `/hello` timestamp.
- **First three checks:**
  1. Confirm the node is an active spoke: `SELECT node_id, node_group, status, last_seen FROM hs_node WHERE node_id = 'store-017';` and compare `last_seen` with the metric.
  2. Check the agent process and its network/TLS path; a bad token gives `401 unauthorized` and a 5 minute backoff, a blocked/disabled node gives `403 node_blocked` and retries `/hello` every 5 minutes (spec section 7).
  3. Check the node's health/admin metrics and logs for repeated hello errors, and confirm `agent.hub_url`, `agent.token_file`, `agent.tls_ca_file` in config (spec section 10).

### 3. Default partition rows / future partitions

- **Metric expression / threshold:** `hubsync_default_partition_rows > 0` (must be 0), or fewer than 2 future partitions attached for `hs_txn`/`hs_outbox` (spec section 10). `hubsync_default_partition_rows` is rows in the DEFAULT partitions; `hubsync_outbox_partitions` is the number of attached daily partitions (section 10 has no separate future-partition metric, so inspect partitions via SQL as well).
- **First three checks:**
  1. Count DEFAULT rows directly on the hub:
     ```sql
     SELECT count(*) AS txn_default_rows FROM hs_txn_default;
     SELECT count(*) AS outbox_default_rows FROM hs_outbox_default;
     ```
  2. List attached partitions and check coverage through today plus 3 days:
     ```sql
     SELECT p.relname AS parent, c.relname AS partition
     FROM pg_inherits i
     JOIN pg_class c ON c.oid = i.inhrelid
     JOIN pg_class p ON p.oid = i.inhparent
     WHERE p.relname IN ('hs_txn', 'hs_outbox')
     ORDER BY p.relname, c.relname;
     ```
  3. Check that the janitor is running every 5 minutes and creating partitions one day at a time up to 3 days ahead; if a DEFAULT partition holds rows the janitor alerts and moves each such day's rows into the day partition in one transaction (spec section 10). Check for blocked operations: long/idle transactions prevent partition drops (`idle_in_transaction_session_timeout` 60 s on application roles; spec sections 5, 10).

### 4. Commit ticket waiters

- **Metric expression / threshold:** `hubsync_commit_ticket_waiters > 20` for 5 minutes (commit ceiling reached; spec section 10). `hubsync_commit_ticket_waiters` is sessions waiting on the commit ticket lock, sampled from `pg_locks`.
- **First three checks:**
  1. Inspect sessions and lock waits on the hub/spoke database:
     ```sql
     SELECT pid, state, xact_start, wait_event_type, wait_event, query
     FROM pg_stat_activity
     WHERE state <> 'idle' OR xact_start IS NOT NULL
     ORDER BY xact_start NULLS LAST LIMIT 20;
     ```
  2. Check for forbidden patterns on synchronised databases: `SET CONSTRAINTS ALL IMMEDIATE` in capturing transactions and prepared (two-phase) transactions (`SELECT * FROM pg_prepared_xacts;`); both cause ticket-lock stalls (spec sections 5, 15).
  3. Check application write batching on bulk tables (HHT count lines in chunks of 500 to 2,000 rows per transaction) and expected capturing commit rate against the commit ticket ceiling (roughly 500 to 2,000 capturing commits/s per node; spec sections 5, 14).

### 5. Failed batch or blocked peer channel

- **Metric expression / threshold:** any batch in `failed` or any peer channel `blocked` (spec section 10). Counter: `hubsync_batches_total{channel,direction,result}` includes `failed`; alert on an increase (`increase(hubsync_batches_total{result="failed"}[5m]) > 0`) and verify state in SQL.
- **First three checks:**
  1. Find failed batches on the sending side: `SELECT batch_id, peer, channel, from_no, to_no, status, attempts, last_error, created_at FROM hs_batch WHERE status = 'failed' ORDER BY created_at;`.
  2. Read `last_error` and check the blocked node/channel status: `SELECT node_id, node_group, status, last_seen FROM hs_node WHERE status = 'blocked' ORDER BY node_id;`. Use runbook `blocked-channel.md` for `admin batch retry|skip` and `dead_letter`.
  3. Check dead letters and recent apply errors: `SELECT id, at, batch_id, commit_no, error FROM hs_dead_letter ORDER BY id DESC LIMIT 20;`; logs carry `peer`, `batch_id`, `table`. `max_attempts` defaults to 10; `on_row_error` defaults to `block`.

### 6. Clock skew

- **Metric expression / threshold:** `abs(hubsync_clock_skew_seconds{peer="store-017"}) > 2` on a node that uses LWW tables (spec section 10; metric is peer clock minus hub clock). Threshold is 2 seconds.
- **First three checks:**
  1. Confirm the node uses a last-write-wins table (for example a `customer` route with `lww = true`): `SELECT route_id, table_name, from_group, to_group, lww FROM hs_route WHERE lww ORDER BY route_id;`.
  2. Check NTP/time sync on both the spoke and hub hosts, and the peer's reported clock in `/v1/hello` (spec section 8).
  3. Review recent conflict decisions on LWW tables: `SELECT table_name, decision, count(*) FROM hs_conflict_log GROUP BY table_name, decision ORDER BY table_name, decision;`; skew can pick a surprising winner, keeping shared tables few and using NTP mitigates it (spec sections 8, 15).

## Verification

- For every alert, confirm the query result matches the metric value that fired.
- SQL state cross-checks (spec section 10 metric names): `hs_batch` (failed), `hs_node` (status/last_seen), `hs_cursor` (acked progress), `hs_txn_default`/`hs_outbox_default` (must be empty), `hs_dead_letter`, `hs_conflict_log`.
- Metric names used (spec section 10): `hubsync_outbox_rows`, `hubsync_outbox_partitions`, `hubsync_default_partition_rows`, `hubsync_peer_lag_seconds`, `hubsync_peer_backlog_rows`, `hubsync_peer_last_seen_timestamp`, `hubsync_batches_total`, `hubsync_rows_applied_total`, `hubsync_apply_duration_seconds`, `hubsync_commit_ticket_waiters`, `hubsync_conflicts_total`, `hubsync_clock_skew_seconds`.

## Rollback and failure modes

- **Alert from missing metrics / scrape failure:** check the hub admin listener binding and `/metrics` scrape target; the admin listener is never public (spec section 10).
- **False-positive lag after restore or a new spoke load:** expected while rewound spokes re-push and snapshot loads complete; verify against `hs_cursor`, `hs_batch` and `/v1/hello` status before acting (spec sections 9, 10; runbook `hub-restore.md`).
- **Alert storms during a stocktake night:** `429 channel_busy` backpressure and rising `stocktake` backlog can be normal while `trading` stays under its threshold; follow runbook `stocktake-night.md` and avoid changing priorities mid-run (spec section 14).
- **Default partition alert:** keep the janitor running and let it repair each day; do not delete rows from DEFAULT partitions by hand (spec section 10).
- **Commit-ticket saturation:** batch bulk application writes and remove forbidden patterns; long transactions delay only themselves but prepared transactions and `SET CONSTRAINTS ALL IMMEDIATE` stall ticket acquisition (spec sections 5, 15).
- **Failed/blocked alert:** follow runbook `blocked-channel.md`; `skip` loses data on purpose and is logged at `WARN`.
