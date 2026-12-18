# Alerts

## Purpose

Reference for every alert in spec section 10 and in `deploy/observability/rules/hubsync.rules.yml`: the metric expression, threshold, severity, meaning, first checks and fix. Metrics come from the hub and agent admin listeners `/metrics` (`hubsync_*` names in spec section 10); do not expose those listeners publicly (spec section 10).

## Preconditions

- Prometheus scrapes the hub and agent admin listeners (see `deploy/observability/prometheus.yml`; the admin listeners are bound to localhost or a private interface, spec section 10).
- The rule file `deploy/observability/rules/hubsync.rules.yml` is loaded by Prometheus and the dashboard `deploy/observability/grafana/dashboards/hubsync.json` is provisioned by Grafana.
- You can read metrics and query the hub's `hs_*` tables as `hubsync` or a read-only operator role.
- You know the hub configuration values in spec section 10: `channel_backlog_limit`, `max_outbox_age`, `apply_workers`, `on_row_error`.

## Status

Status: the three apply metrics of spec section 10 are exported under their spec names, and rules and dashboards use them: `hubsync_batches_total{channel,direction,result}`, `hubsync_rows_applied_total{channel,table,path}` and `hubsync_apply_duration_seconds{channel}`. The pre-spec names stay exported for one release and are **deprecated** (their `# HELP` says so): `hubsync_push_batches_total`, `hubsync_pull_batches_total`, `hubsync_push_duration_seconds` and `hubsync_apply_path_total`. Migrate any private dashboard or alert to the spec names; the deprecated ones will be removed in the next release. The exported names are listed in the [root README](../../README.md#cli-metrics-and-docs). `HubsyncFuturePartitionsLow` uses `hubsync_outbox_partitions` as a proxy because section 10 has no separate future-partition metric; confirm future coverage with the SQL check in that entry.

#### Meaning of the `hubsync_batches_total` labels

Spec section 10 names the `direction` label but does not define its values; this is the implemented contract.

| `direction` | Counted by | Meaning |
| --- | --- | --- |
| `sent` | agent push loop; hub when the agent acks a pulled batch | The node transmitted a batch and the peer gave a final answer. |
| `received` | hub push handler; agent pull loop | The node received a batch over the wire and finished it. |
| `applied` | the applier (`Apply`), on both hub and agent | Database-level outcome of one `Apply` call. |

`result` is `applied`, `duplicate` or `failed`. `failed` is a final failure (`apply_failed`, `bad_batch`, or a `blocked` channel, which is the same failed batch) and is counted once per failed batch attempt. Retried, held (`schema_mismatch`, `reload_required`), `unavailable` and empty batches are not counted. One batch is counted once per direction, so never sum across `direction` when you want a batch count: filter on one direction (alerts use all directions on purpose, a failed batch is worth an alert from any side). `hubsync_rows_applied_total` `path` is `fast` or `sequential`; the applier's internal `fallback` path (fast attempt rolled back, whole batch replayed row by row) is counted as `sequential`, and rows of a rolled-back attempt or of dead-lettered batches are not counted.

### Skipped rows (`hubsync_rows_skipped_total`)

`hubsync_rows_skipped_total{channel,table,reason}` counts rows of a pushed batch that the hub skipped. `reason="no_route"` means no enabled route sends that table from the pushing node's group to `hub` (a table with no `store->hub` route, or one routed only `hub->store`, which is hub-owned). Skipped rows are not applied, not relayed and not failed: the batch is acknowledged, so the channel does not block and `hubsync_batches_total` shows it as applied. The hub logs one WARN per (node, table) per 10 minutes naming the node and the table, never row data, plus an ERROR-level hourly summary per node; it also writes `hs_meta` key `push_skipped:<node_id>` for the console until a clean push replaces it. A steady rate means a spoke captures a table the hub does not accept: add the `store->hub` route to `sync.yaml`, or remove the table from that spoke. Rows captured before a route existed are skipped for good; after adding the route run `hubsync admin backfill --table T` on the spoke to resend them (spec section 6). No alert rule uses this counter; check `sum by (node)`-style questions in the hub log, since the counter has no node label.

### Rejected rows (`hubsync_rows_rejected_total`)

`hubsync_rows_rejected_total{channel,reason}` counts rows rejected by hub-side validation on `/v1/push`: `origin_mismatch` (row origin is not the authenticated node) or `owner_violation` (the table's `owner_key` value is not the pushing node's `owner_id`). The whole batch is rejected as `bad_batch`, nothing is applied, and the console/status show the node's `push_error` until its next successful push. Investigate the spoke's capture or schema configuration; do not retry blindly.

## Alert entries

### HubsyncTradingLagHigh

**Severity:** critical

**Meaning:** `(hubsync_peer_lag_seconds{channel="trading"} > 900) or (hubsync_peer_reported_lag_seconds{channel="trading"} > 900)` for 10 minutes. `hubsync_peer_lag_seconds` is the age of the oldest hub-to-store outbox transaction not acked by the peer (from the hub's `hs_txn` and `hs_cursor`); `hubsync_peer_reported_lag_seconds` is the age of the oldest store-to-hub transaction not acked, as last reported by the spoke in `/v1/hello` telemetry (`lag.oldest_age_s`). Default `deploy/sync.yaml` routes `trading` store-to-hub only, so the reported metric is the one that fires there (spec sections 7, 10).

**First check:**
1. Check both directions and freshness: `hubsync_peer_reported_lag_seconds{peer,channel="trading"}` (store-to-hub from the spoke's last hello, absent until reported), `hubsync_peer_lag_seconds{peer,channel="trading"}` (hub-to-store outbox), `hubsync_peer_backlog_rows{peer,channel}` (hub outbox), and `hubsync_peer_last_seen_timestamp{peer}` (a stale last seen means the reported lag is old and the spoke may be offline).
2. Check the sending side's cursor and open batches: `SELECT peer, channel, acked_no, updated_at FROM hs_cursor ORDER BY peer, channel;` and `SELECT batch_id, peer, channel, status, attempts, last_error FROM hs_batch WHERE status <> 'acked' ORDER BY created_at;` (on the hub for hub-to-store, on the spoke for store-to-hub; spec section 3). For a spoke-held store-to-hub backlog, inspect the spoke's `hs_outbox` and `hs_cursor` for peer `hub`.
3. Check node status and logs: `SELECT node_id, node_group, status, last_seen FROM hs_node ORDER BY node_id;` and hub/agent structured logs (`node_id`, `peer`, `batch_id`, `table`; never row contents).

**Fix:** Clear the blocking cause on the trading channel: resume a blocked or failed batch with `hubsync admin batch retry` or, for poison data, `hubsync admin batch skip --confirm`; restore a stalled spoke via `/hello` and `hs_node.status`; keep `trading` reserved workers and priority intact and follow runbook `stocktake-night.md` during stocktake pressure.

### HubsyncCatalogLagHigh

**Severity:** warning

**Meaning:** `hubsync_peer_lag_seconds{channel="catalog"} > 3600`. Age of the oldest hub-to-store catalog outbox transaction not acked by the peer (from the hub's `hs_txn` and `hs_cursor`; spec section 10).

**First check:**
1. Compare per-peer lag and backlog: `hubsync_peer_lag_seconds{peer,channel="catalog"}` and `hubsync_peer_backlog_rows{peer,channel="catalog"}` (both hub-to-store outbox metrics).
2. Inspect cursors and open catalog batches: `SELECT peer, channel, acked_no, updated_at FROM hs_cursor WHERE channel = 'catalog' ORDER BY peer;` and `SELECT batch_id, peer, channel, status, attempts, last_error FROM hs_batch WHERE channel = 'catalog' AND status <> 'acked' ORDER BY created_at;`.
3. Check `hs_node` status and hub/agent logs for the affected peer.

**Fix:** Retry or skip the stuck catalog batch using `hubsync admin batch retry` / `hubsync admin batch skip --confirm` after fixing the cause; if a spoke is offline or blocked, restore connectivity/sync with runbook `blocked-channel.md` and confirm the cursor advances.

### HubsyncStocktakeLagHigh

**Severity:** warning

**Meaning:** `(hubsync_peer_lag_seconds{channel="stocktake"} > 21600) or (hubsync_peer_reported_lag_seconds{channel="stocktake"} > 21600)`. `hubsync_peer_lag_seconds` is the age of the oldest hub-to-store outbox transaction not acked; `hubsync_peer_reported_lag_seconds` is the age of the oldest store-to-hub stocktake transaction not acked, as last reported by the spoke in `/v1/hello` telemetry (`lag.oldest_age_s`). Default `deploy/sync.yaml` routes `stocktake` store-to-hub only, so the reported metric is the one that fires there (spec sections 7, 10).

**First check:**
1. Check both directions and freshness: `hubsync_peer_reported_lag_seconds{peer,channel="stocktake"}` (store-to-hub from the spoke's last hello), `hubsync_peer_lag_seconds{peer,channel="stocktake"}`, and `hubsync_peer_backlog_rows{peer,channel="stocktake"}` (hub outbox); confirm `hubsync_peer_last_seen_timestamp{peer}` is recent so the reported value is fresh.
2. Check open stocktake batches and cursor progress: `SELECT batch_id, peer, channel, status, attempts, last_error, created_at FROM hs_batch WHERE channel = 'stocktake' AND status <> 'acked' ORDER BY created_at;` and `SELECT peer, acked_no, updated_at FROM hs_cursor WHERE channel = 'stocktake';` (on the spoke for store-to-hub, on the hub for hub-to-store).
3. Confirm expected stocktake burst and hub admission/apply capacity: `hubsync_admission_total`, `hubsync_apply_workers_in_use`, and `hubsync_commit_ticket_waiters`.

**Fix:** Let stocktake drain through admission backpressure if `trading` is healthy; retry a failed stocktake batch or skip poison data with confirmation; follow runbook `stocktake-night.md` and do not change priorities mid-run.

### HubsyncPeerLastSeenStale

**Severity:** warning

**Meaning:** `time() - hubsync_peer_last_seen_timestamp > 3600`: last successful `/hello` older than 1 hour for a peer (spec section 10). The metric has no active flag, so confirm the spoke is active.

**First check:**
1. Confirm the node is an active spoke: `SELECT node_id, node_group, status, last_seen FROM hs_node WHERE node_id = 'store-017';` and compare `last_seen` with the metric.
2. Check the agent process and its network/TLS path; a bad token gives `401 unauthorized` and a 5 minute backoff, a blocked/disabled node gives `403 node_blocked` and retries `/hello` every 5 minutes (spec section 7).
3. Check the node's health/admin metrics and logs for repeated hello errors, and confirm `agent.hub_url`, `agent.token_file`, `agent.tls_ca_file` in config (spec section 10).

**Fix:** Restore the spoke agent process, network path, TLS trust or token from runbook `add-a-spoke.md` / `spoke-replacement.md`; if the node is disabled, follow the documented enable path rather than editing `hs_node` blindly.

### HubsyncDefaultPartitionRows

**Severity:** critical

**Meaning:** `hubsync_default_partition_rows > 0`. Rows landed in `hs_txn_default` or `hs_outbox_default`; the value must be 0 (spec section 10).

**First check:**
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
3. Check that the janitor is running every 5 minutes and creating partitions one day at a time up to 3 days ahead; check for long/idle transactions that block partition operations (`idle_in_transaction_session_timeout` 60 s on application roles; spec sections 5, 10).

**Fix:** Keep the janitor running and let it repair each day's rows into the day partition in one transaction; do not delete rows from DEFAULT partitions by hand. Fix long-running transactions or missing `hs_ensure_partitions` calls if the janitor cannot repair.

### HubsyncFuturePartitionsLow

**Severity:** warning

**Meaning:** `hubsync_outbox_partitions < 3`. The spec asks to alert when fewer than 2 future partitions are attached; `hubsync_outbox_partitions` counts all attached daily partitions (today plus 3 days normally gives 4) and is the available proxy.

**First check:**
1. List attached `hs_outbox` partitions and their bounds:
   ```sql
   SELECT c.relname, pg_get_expr(c.relpartbound, c.oid)
   FROM pg_inherits i
   JOIN pg_class c ON c.oid = i.inhrelid
   WHERE i.inhparent = 'hs_outbox'::regclass
     AND i.inhrelid <> 'hs_outbox_default'::regclass
   ORDER BY c.relname;
   ```
2. Confirm partitions exist for today and at least the next 2 days (janitor creates today through today+3).
3. Check janitor logs for failed partition creation and blocking locks.

**Fix:** Let the 5-minute janitor run create missing partitions one day at a time; if it is failing, clear the blocking transaction/lock and rerun the janitor, or call `SELECT hs_ensure_partitions((now() AT TIME ZONE 'UTC')::date, 4);` after understanding the failure.

### HubsyncCommitTicketWaitersHigh

**Severity:** critical

**Meaning:** `hubsync_commit_ticket_waiters > 20` for 5 minutes: commit ticket ceiling reached (spec section 10).

**First check:**
1. Inspect sessions and lock waits on the database:
   ```sql
   SELECT pid, state, xact_start, wait_event_type, wait_event, query
   FROM pg_stat_activity
   WHERE state <> 'idle' OR xact_start IS NOT NULL
   ORDER BY xact_start NULLS LAST LIMIT 20;
   ```
2. Check for forbidden patterns on synchronised databases: `SET CONSTRAINTS ALL IMMEDIATE` in capturing transactions and prepared (two-phase) transactions (`SELECT * FROM pg_prepared_xacts;`); both cause ticket-lock stalls (spec sections 5, 15).
3. Check application write batching on bulk tables (HHT count lines in chunks of 500 to 2,000 rows per transaction) and expected capturing commit rate against the commit ticket ceiling (roughly 500 to 2,000 capturing commits/s per node; spec sections 5, 14).

**Fix:** Batch bulk application writes and remove forbidden patterns; long transactions delay only themselves but prepared transactions and `SET CONSTRAINTS ALL IMMEDIATE` stall ticket acquisition.

### HubsyncBatchFailed

**Severity:** critical

**Meaning:** `increase(hubsync_batches_total{result="failed"}[5m]) > 0`: any batch in `failed`, from any direction (spec section 10). The `direction` label shows which side saw it.

**First check:**
1. Find failed batches on the sending side: `SELECT batch_id, peer, channel, from_no, to_no, status, attempts, last_error, created_at FROM hs_batch WHERE status = 'failed' ORDER BY created_at;`.
2. Read `last_error` and check the blocked node/channel status: `SELECT node_id, node_group, status, last_seen FROM hs_node WHERE status = 'blocked' ORDER BY node_id;`. Use runbook `blocked-channel.md` for `admin batch retry|skip` and `dead_letter`.
3. Check dead letters and recent apply errors: `SELECT id, at, batch_id, commit_no, error FROM hs_dead_letter ORDER BY id DESC LIMIT 20;`; logs carry `peer`, `batch_id`, `table`. `max_attempts` defaults to 10; `on_row_error` defaults to `block` (the hub writes `hub.on_row_error` to `hs_meta` at start; check `SELECT value FROM hs_meta WHERE key = 'on_row_error';`).

**Fix:** Fix the root cause from `last_error` (schema, constraint, receiver failure), then `hubsync admin batch retry ID`; if the batch is poison and data loss is accepted, `hubsync admin batch skip ID --confirm`. Follow runbook `blocked-channel.md`; do not retry blindly.

### HubsyncChannelBlocked

**Severity:** critical

**Meaning:** `increase(hubsync_pull_batches_total{result="blocked"}[5m]) > 0` (deprecated name kept on purpose: spec section 10 has no `blocked` result for `hubsync_batches_total`, which counts it as `failed`; this rule moves when the spec adds one): a peer channel returned `blocked` after reaching the failed-attempt limit (spec section 10).

**First check:**
1. Check open/failed batches for the channel: `SELECT batch_id, peer, channel, status, attempts, last_error FROM hs_batch WHERE status IN ('failed','sent','ready') ORDER BY created_at;`.
2. Check hub/agent logs for `channel blocked`, the batch id, and `max_attempts`; check `hs_node.status` for `blocked`.
3. Inspect `hs_dead_letter` and apply errors for the channel.

**Fix:** Use runbook `blocked-channel.md`: fix the cause and `hubsync admin batch retry ID`, or skip poison data with `hubsync admin batch skip ID --confirm`; the channel unblocks only after the failed batch is retried or skipped.

### HubsyncClockSkewHigh

**Severity:** warning

**Meaning:** `abs(hubsync_clock_skew_seconds) > 2` on a node that uses LWW tables (spec section 10; metric is peer clock minus hub clock).

**First check:**
1. Confirm the node uses a last-write-wins table (for example a `customer` route with `lww = true`): `SELECT route_id, table_name, from_group, to_group, lww FROM hs_route WHERE lww ORDER BY route_id;`.
2. Check NTP/time sync on both the spoke and hub hosts, and the peer's reported clock in `/v1/hello` (spec section 8).
3. Review recent conflict decisions on LWW tables: `SELECT table_name, decision, count(*) FROM hs_conflict_log GROUP BY table_name, decision ORDER BY table_name, decision;`; skew can pick a surprising winner, keeping shared tables few and using NTP mitigates it (spec sections 8, 15).

**Fix:** Fix NTP/time synchronization on the affected host; keep shared LWW tables few and review `hs_conflict_log` for wrong winners until skew returns within 2 seconds.


### HubsyncNodeBlocked

**Severity:** critical

**Meaning:** `hubsync_node_blocked{peer} > 0`. The metric is exported by the hub collector as 1 for every store node whose `hs_node.status` is `blocked` (a failed batch reached `max_attempts` or an operator blocked the node). Disabled/paused nodes (`disabled`) are not included.

**First check:**
1. Find the blocked nodes and the failed batch that blocked them: `SELECT node_id, status, last_seen FROM hs_node WHERE status = 'blocked' ORDER BY node_id;` and `SELECT batch_id, peer, channel, status, attempts, last_error FROM hs_batch WHERE status = 'failed' ORDER BY created_at;`.
2. Read the node's `push_error` record and hub logs for the channel/failed ack; the hub rejects `/v1/hello`, `/v1/config`, `/v1/push`, `/v1/pull` and load endpoints for a blocked node with `403 node_blocked`.

**Fix:** Follow runbook `blocked-channel.md`: fix the root cause from `last_error`, then `hubsync admin batch retry BATCH_ID` (or `hubsync admin batch skip BATCH_ID --confirm` if losing the poison transaction is accepted). `/hello` does not clear a `blocked` or `disabled` `hs_node` status: it keeps returning `403 node_blocked` and its `last_seen` is not refreshed. Change the status with the console or `hubsync admin node reload --node N` as appropriate; never edit `hs_node` by hand.

### HubsyncPushError

**Severity:** warning

**Meaning:** `hubsync_push_error{peer} > 0`. The metric is exported as 1 for each store node with an `hs_meta` key `push_error:<node_id>`: the hub rejected that node's last `/v1/push` with `apply_failed`, `bad_batch` or `too_large` and has not yet seen a successful push to clear it. The stored record is JSON with `at`, `code`, `message`, `channel` and never contains row data.

**First check:**
1. Read the record on the hub: `SELECT key, value FROM hs_meta WHERE key LIKE 'push_error:%';` and the node's status: `SELECT node_id, status, last_seen FROM hs_node WHERE node_id = 'store-017';`.
2. Check the console Errors page, `hubsync status`, failed batches and hub logs for the node; validate the sync config schema and any ownership/origin rejection messages.

**Fix:** Fix the cause (schema mismatch, constraint, ownership/origin violation or oversized transaction), then retry or skip the failed batch per runbook `blocked-channel.md`. The hub deletes `push_error:<node>` automatically on the node's next successful push; do not delete the key by hand.

### HubsyncRowsRejected

**Severity:** critical

**Meaning:** `sum by (channel, reason) (rate(hubsync_rows_rejected_total[5m])) > 0`. A pushed batch contained rows rejected by hub-side ownership/origin validation: `reason="origin_mismatch"` (row origin is not the authenticated pushing node) or `reason="owner_violation"` (an `owner_key` value is not the pushing node's owner id). The whole batch is rejected.

**First check:**
1. Check the node's `push_error:<node>` record and hub logs for the rejected batch, channel and ownership/origin error; logs name the node, channel and SQLSTATE/constraint, never row values.
2. Check the node's sync config and ownership setup (`hubsync admin ownership check`, `owner_key` routes) and whether a spoke agent is misconfigured or using a token/config for another node.

**Fix:** Treat repeated rejections as a data-integrity or credential-leak signal: verify the spoke's node id/token pair and `admin ownership check`, fix the misconfigured node or route, then let the batch retry or follow runbook `blocked-channel.md`. Rotate the node token with `hubsync admin node token rotate --node N --grace 0` if the token may be compromised.

### HubsyncDBPoolSaturated

**Severity:** warning

**Meaning:** `increase(hubsync_db_pool_saturated_total[5m]) > 0`. A hub database request class (`class` label: `apply`, `pull`, `control`, `admin`) was full and a request was rejected instead of queueing. The metrics (`hubsync_db_pool_in_use`, `hubsync_db_pool_limit`, `hubsync_db_pool_saturated_total`) come from the hub's per-class request pools (`internal/hub/pools.go`).

**First check:**
1. Check which class is saturated: `hubsync_db_pool_in_use{class}`, `hubsync_db_pool_limit{class}`, `hubsync_db_pool_saturated_total{class}`, plus `hubsync_apply_workers_in_use` and `hubsync_admission_total{channel,result}`.
2. Check active database sessions and slow queries (`pg_stat_activity`), long apply batches, and whether a stocktake burst or one channel is consuming the shared apply class.

**Fix:** Reduce load on the saturated class (let the backlog drain, stagger bulk jobs, retry later); if the hub host and PostgreSQL have headroom, raise `hub.pull_pool_size`, `hub.hello_pool_size`, `hub.admin_pool_size` or `hub.apply_workers` as configured for the deployment. Do not skip batches or change priorities mid-burst.

### HubsyncDBPoolPressure

**Severity:** warning

**Meaning:** `hubsync_db_pool_in_use / hubsync_db_pool_limit > 0.9` for 5 minutes for a class label (`apply`, `pull`, `control`, `admin`). The hub database request class has been under sustained pressure. The metrics (`hubsync_db_pool_in_use`, `hubsync_db_pool_limit`, `hubsync_db_pool_saturated_total`) come from the hub's per-class request pools (`internal/hub/pools.go`).

**First check:**
1. Confirm the ratio and class in `hubsync_db_pool_in_use` and `hubsync_db_pool_limit`, and compare with `hubsync_admission_total` and `hubsync_apply_workers_in_use`.
2. Check for slow applies, blocked channels or a backlog burst in `hs_batch`/`hs_cursor` and PostgreSQL wait events.

**Fix:** Let the burst drain or throttle bulk publishers; raise the class limit only after checking PostgreSQL `max_connections` headroom (`hubsync doctor` checks the hub pool total `apply_workers + pull_pool_size + hello_pool_size + admin_pool_size + 4`). Follow runbook `stocktake-night.md` for stocktake pressure.

## Verification

- For every alert, confirm the query result matches the metric value that fired.
- SQL state cross-checks (spec section 10 metric names): `hs_batch` (failed), `hs_node` (status/last_seen), `hs_cursor` (acked progress), `hs_txn_default`/`hs_outbox_default` (must be empty), `hs_dead_letter`, `hs_conflict_log`.
- Metric names used (spec section 10): `hubsync_outbox_rows`, `hubsync_outbox_partitions`, `hubsync_default_partition_rows`, `hubsync_peer_lag_seconds`, `hubsync_peer_backlog_rows`, `hubsync_peer_reported_lag_seconds`, `hubsync_peer_last_seen_timestamp`, `hubsync_batches_total`, `hubsync_rows_applied_total`, `hubsync_apply_duration_seconds`, `hubsync_commit_ticket_waiters`, `hubsync_conflicts_total`, `hubsync_clock_skew_seconds`, `hubsync_node_blocked`, `hubsync_push_error`, `hubsync_rows_rejected_total{channel,reason}`, `hubsync_db_pool_in_use`, `hubsync_db_pool_limit` and `hubsync_db_pool_saturated_total`.

## Rollback and failure modes

- **Alert from missing metrics / scrape failure:** check the hub/agent admin listener binding and `/metrics` scrape target; the admin listeners are never public (spec section 10).
- **False-positive lag after restore or a new spoke load:** expected while rewound spokes re-push and snapshot loads complete; verify against `hs_cursor`, `hs_batch` and `/v1/hello` status before acting (spec sections 9, 10; runbook `hub-restore.md`).
- **Alert storms during a stocktake night:** `429 channel_busy` backpressure and rising `stocktake` backlog can be normal while `trading` stays under its threshold; follow runbook `stocktake-night.md` and avoid changing priorities mid-run (spec section 14).
- **Default partition alert:** keep the janitor running and let it repair each day; do not delete rows from DEFAULT partitions by hand (spec section 10).
- **Commit-ticket saturation:** batch bulk application writes and remove forbidden patterns; long transactions delay only themselves but prepared transactions and `SET CONSTRAINTS ALL IMMEDIATE` stall ticket acquisition (spec sections 5, 15).
- **Failed/blocked alert:** follow runbook `blocked-channel.md`; `skip` loses data on purpose and is logged at `WARN`.
