# Stocktake night

## Purpose

Operate a store stocktake burst without delaying sales: keep `stocktake` at priority 90 with no reserved hub workers, understand `429 channel_busy` backpressure, stagger posting, and watch peer backlog and lag metrics. Stocktake data is 100,000 scanned count lines and about 30,000 adjustment rows per store in the throughput budget (estimates, verified in M4; spec section 14).

## Preconditions

- The hub configuration is loaded with `hub.channel_backlog_limit` (one store's unacked hub-outbox rows on a channel before that store's push on the channel gets `429 channel_busy`; spec sections 10, 14) and `hub.apply_workers`.
- `sync.yaml` (see `deploy/sync.yaml`) keeps `stocktake` at priority 90 with no reserved workers, and keeps `trading` at priority 20 with reserved workers so trading latency holds during a stocktake night (spec sections 6, 14; T-CHAN-1). Check the applied rows:

  ```sql
  SELECT channel, priority, max_rows, max_bytes, reserved_workers, enabled
  FROM hs_channel ORDER BY priority;
  ```

- The store service writes count lines in chunks of 500 to 2,000 lines per transaction (multi-row `INSERT` or `COPY`), not one transaction per scan, keeping capturing commits below the commit ticket ceiling (spec section 14).
- A stocktake posting is one transaction: the header moves to `posted` and all adjustment rows are inserted together (spec section 14). `stocktake_line` and `stock_adjustment` use statement capture mode; `stocktake` uses row mode; `stock_movement` stays in `trading` (spec section 14).
- NTP runs on every node (clock skew affects LWW and is alerted above 2 s; spec sections 8, 10).
- Head office can stagger posting times by region; Hubsync does not require it but benefits from it (spec section 14).

## Status

Status: no `hubsync` admin commands are required for the stocktake itself; verify the applied channels and routes with `hubsync admin plan -f sync.yaml` — implemented; compare nodes after the drain with `hubsync admin verify` — implemented.

## Steps

1. Before the stocktake window, confirm the applied channel layout on the hub matches `deploy/sync.yaml` (priority 10/20/30/90, `trading` reserved workers, `stocktake` reserved workers absent/0). Use `hubsync admin plan -f sync.yaml` or the `hs_channel` query in Preconditions.

2. Confirm the hub processes are healthy and running with the intended `apply_workers`, `channel_backlog_limit` and `on_row_error` settings from the hub config (spec section 10). The hub admin listener `/metrics` is bound to localhost or a private interface, never public.

3. Stagger posting times by region where possible. Sales keep flowing on `trading` (priority 20, reserved workers) while `stocktake` (priority 90, no reserved workers) consumes only shared workers, so a stocktake backlog cannot take the workers `trading` needs (spec sections 6, 14).

4. Watch admission control. A `stocktake` push with no free apply slot for the channel gets `429 channel_busy` for that channel only. `channel_backlog_limit` separately bounds one store's own unacked hub-outbox rows for a channel: if that store's backlog for the channel exceeds the limit, its pushes on that channel get `429 channel_busy` with a 30 s retry; other stores are never counted, and pulls stay open to drain it. Because stocktake in `deploy/sync.yaml` has only `store->hub` routes, its hub outbox backlog is 0 and the burst is paced by apply admission and the store outbox. The agent waits `retry_after_s`, keeps other channels running, and data waits safely in the store outbox; nothing is lost and order is kept (spec sections 7, 14; T-CHAN-2). Do not "fix" a 429 by raising limits during the burst unless the hub has spare capacity.

5. Watch hub bulk and per-peer metrics during the night (spec section 10):

   - `hubsync_peer_backlog_rows{peer,channel="stocktake"}` — rows waiting for each peer in the hub outbox (zero for a store->hub-only stocktake).
   - `hubsync_peer_reported_lag_seconds{peer,channel="stocktake"}` — age of the oldest store-to-hub stocktake transaction not acked, as last reported by the spoke in `/v1/hello` telemetry (`lag.oldest_age_s`); this is the inbound lag the 6-hour alert watches.
   - `hubsync_peer_lag_seconds{peer,channel="stocktake"}` — age of the oldest hub-to-store outbox transaction not acked by the peer (zero for a store->hub-only stocktake).
   - `hubsync_outbox_rows{channel="stocktake"}` — rows in live outbox partitions on this node (on a spoke, rows captured for store->hub).
   - `hubsync_outbox_partitions`, `hubsync_default_partition_rows` (must be 0).
   - `hubsync_batches_total{channel="stocktake",direction,result}` and `hubsync_rows_applied_total{channel="stocktake",table,path}`.
   - `hubsync_commit_ticket_waiters` — sessions waiting on the commit ticket lock.
   - `hubsync_apply_duration_seconds{channel="stocktake"}`.
   - `hubsync_peer_reported_lag_seconds{channel="trading"}` — sales must stay within their 900 s alert threshold; check `hubsync_peer_lag_seconds{channel="trading"}` too if a hub-to-store trading flow exists.

   What lag is normal: the alert thresholds are `trading` above 900 s for 10 minutes, `catalog` above 1 hour, `stocktake` above 6 hours (spec section 10). Trading and stocktake alerts cover both hub-to-store outbox lag and peer-reported store-to-hub lag. A growing `stocktake` backlog with a rising `429 channel_busy` rate and a stable `trading` lag is expected backpressure, not loss. The throughput budget estimates about 130,000 rows (about 65 MB uncompressed) in a store outbox per stocktake, about 35 seconds upload over a 2 Mbit/s store link with zstd, and about 22 minutes for 100 stores posting on one night at 10,000 rows/s (spec section 14; estimates verified in M4).

6. Watch that sales are protected: `trading` keeps its reserved workers and priority; if `trading` lag approaches its alert threshold, inspect the hub apply backlog and `hubsync_apply_duration_seconds{channel="trading"}` rather than changing channel priorities mid-run.

7. After posting drains, check the bulk tables on the hub and confirm per-node lag and backlog return to normal. Compare with `hubsync admin verify --table T --node N --hub-dsn HUB_DSN --node-dsn NODE_DSN` (or set `HUBSYNC_VERIFY_HUB_DSN` / `HUBSYNC_VERIFY_NODE_DSN`); exit codes are 0 equal, 3 differences found, 1 error, and optional flags are `--ranges`, `--where` and `--json`.

## Verification

- Hub channel layout (priority 90 and no reserved workers for `stocktake`; `trading` reserved workers and priority 20):

  ```sql
  SELECT channel, priority, max_rows, max_bytes, reserved_workers, enabled
  FROM hs_channel ORDER BY priority;
  ```

- Bulk tables and capture modes (statement mode for `public.stocktake_line` and `public.stock_adjustment`, row mode for `public.stocktake`; `stock_movement` in `trading`):

  ```sql
  SELECT table_name, channel, capture_mode
  FROM hs_table
  WHERE table_name IN ('public.stocktake', 'public.stocktake_line',
                       'public.stock_adjustment', 'public.stock_movement')
  ORDER BY table_name;
  ```

- Per-node progress and cursors:

  ```sql
  SELECT node_id, node_group, status, last_seen FROM hs_node ORDER BY node_id;
  SELECT peer, channel, acked_no, updated_at
  FROM hs_cursor WHERE channel = 'stocktake' ORDER BY peer;
  SELECT batch_id, peer, channel, to_no, status, attempts, last_error
  FROM hs_batch WHERE channel = 'stocktake' ORDER BY created_at DESC LIMIT 20;
  ```

- Outbox partitions and DEFAULT partitions (must be empty):

  ```sql
  SELECT count(*) AS txn_default_rows FROM hs_txn_default;
  SELECT count(*) AS outbox_default_rows FROM hs_outbox_default;
  ```

- Metrics: `hubsync_peer_reported_lag_seconds{channel="stocktake"}` and `hubsync_peer_lag_seconds{channel="stocktake"}` drain (store-to-hub reported lag and hub-to-store outbox lag); `hubsync_peer_reported_lag_seconds{channel="trading"}` and `hubsync_peer_lag_seconds{channel="trading"}` stay under 900 s; `hubsync_peer_backlog_rows{channel="stocktake"}` drains; `hubsync_commit_ticket_waiters` stays at or below 20; `hubsync_default_partition_rows` is 0; `hubsync_batches_total{channel,direction,result}` shows no failed stocktake batches.

## Rollback and failure modes

- **`429 channel_busy` storms:** expected under stocktake burst; data stays in the spoke outbox in order. Stagger more regions or wait for the hub backlog to drain; do not skip batches (spec sections 7, 14).
- **`trading` lag high:** verify `trading` reserved workers and priority are applied; check `hubsync_commit_ticket_waiters`, hub apply workers and `hubsync_apply_duration_seconds{channel="trading"}`. Slow captures can be from large unbatched HHT transactions; keep chunks at 500 to 2,000 lines (spec section 14).
- **`hubsync_commit_ticket_waiters` above 20 for 5 minutes:** commit ceiling reached; check for bulk jobs committing per scan, `SET CONSTRAINTS ALL IMMEDIATE`, or prepared transactions, and batch application writes (spec sections 5, 10, 15).
- **Default partition holds rows:** alert fires; keep the janitor running (every 5 minutes) and see alerts runbook. The janitor moves rows for each day into the day partition in one transaction (spec section 10).
- **Poison transaction blocks `stocktake`:** the channel blocks after `max_attempts`; use the blocked-channel runbook (`admin batch retry|skip`, `dead_letter`). Other channels keep flowing (spec sections 8, 14).
- **No command flags are invented here:** `channel_backlog_limit`, `max_outbox_age`, `apply_workers` and `on_row_error` are hub config fields in spec section 10, not CLI flags.
