# Hub restore

## Purpose

Restore the hub after data loss using PostgreSQL PITR, bring the stateless hub processes back, rewind or reload spokes so data the hub no longer holds is re-pushed, and verify convergence. Duplicates are expected and harmless because apply is idempotent.

## Preconditions

- The hub uses a standard PostgreSQL primary/standby setup with PITR backups; there are no replication slots to recreate after failover (spec section 10 "High availability and backup").
- All state is in the hub's Postgres; hub processes are stateless and run two or more behind a load balancer (spec sections 2, 10).
- You have chosen the PITR restore target time (`TS`) and know which spokes had acked data the hub no longer holds.
- You can reach the restored hub database and each spoke, and know the hub/agent configuration files and TLS material.
- Spokes may have kept running or restarted; they retry with backoff (`503 unavailable` backs off with jitter) and `hs_applied_batch` absorbs duplicates (spec sections 7, 8).

## Status

Status: `hubsync hub` — implemented; `hubsync admin rewind --node N --to TS` — implemented; `hubsync admin node reload --node N` — implemented; `hubsync admin verify` — implemented.

The CLI requires `--to` as an RFC3339 timestamp (for example `2026-12-16T02:00:00Z`) and rejects future timestamps (exit 2). `hs_txn.started_at` (migration 00005) is the rewind point: for each channel, `rewind` uses the smallest `commit_no` of a transaction with `started_at >= --to`, sets the cursor to `commit_no - 1` when lower, and deletes batches with `to_no >= commit_no` (spec sections 9 and 10).

Verified by: `test/restore` `TestRestore1_RewindThenConverge` and `TestRestore2_SpokeRestoredFromBackup` on Postgres 18 (2026-12-16), using a same-server snapshot database (logical-restore rehearsal; PITR with WAL replay: not run).

## Steps

1. Restore the hub PostgreSQL database to the PITR target using your PostgreSQL backup tooling, and promote/serve the restored primary. `hs_commit_seq` is replicated with the database; a gap in commit numbers after promotion is possible and harmless (spec section 10).

2. Start the hub processes against the restored database, config and TLS files:

   ```sh
   hubsync hub --config /etc/hubsync/config.yaml
   ```

   Run two or more hub processes as normal behind the load balancer (spec sections 2, 10). The hub ensures its own `hub` node row at startup.

3. For each spoke whose cursors on the hub must be moved back, using the PITR restore target time as `TS` in RFC3339 (for example `--to 2026-12-16T02:00:00Z`; future times and unknown/non-store nodes exit 2) (spec sections 9, 10):

   ```sh
   hubsync admin rewind --node store-017 --to TS
   ```

   `rewind` runs against the hub database and moves the hub's sending cursor for that spoke back; it re-sends hub-origin transactions from `TS` onward. It does not move a spoke's own push cursor, so spoke-owned rows written after the snapshot (which the restored hub lacks) are re-emitted from the spoke that still holds them with `admin backfill` against that spoke's configuration (spec section 9; duplicates are harmless):

   ```sh
   hubsync admin backfill --table public.sale --node store-017
   ```

   Hub-origin changes made after the snapshot are lost by design in the restore; re-apply them on the restored hub and let agents pull them to the spokes.

   To force a full snapshot load of hub-owned tables instead of rewinding the cursor (spec sections 9, 10):

   ```sh
   hubsync admin node reload --node store-017
   ```

   `node reload` sets `needs_load`; the next `/hello` triggers the snapshot load. A node in `needs_load` or `loading` neither pushes nor pulls batches; its outbox keeps growing until the load finishes, bounded by `max_outbox_age`. `node reload` replaces hub-owned tables on the spoke only; the hub keeps its spoke-owned history, and backfill re-sends the spoke-owned rows the spoke still has.

4. Expect duplicates and do not suppress them. Rewound hub-origin batches and backfilled rows may reach a node that already has them; apply is idempotent: the `hs_applied_batch` insert and data changes commit together, and a duplicate batch id rolls back and replies `duplicate` (spec sections 7, 8). If a load is interrupted, the node stays `loading` and the next `/hello` restarts the load from the snapshot step (spec section 9).

5. Let agents reconnect with `/hello` and resume normal cycles. Confirm no node is left in `needs_load` or `loading` unless intended.

## Verification

- On the restored hub, check node status, last seen, cursors and any open batches:

  ```sql
  SELECT node_id, node_group, status, schema_version, last_seen
  FROM hs_node ORDER BY node_id;
  SELECT peer, channel, acked_no, updated_at
  FROM hs_cursor ORDER BY peer, channel;
  SELECT batch_id, peer, channel, status, attempts, last_error, created_at
  FROM hs_batch
  WHERE status IN ('ready', 'sent', 'failed')
  ORDER BY created_at;
  ```

  Expect active nodes, cursors advancing, and no stuck failed/blocked channels. `hs_applied_batch` tracks received batch ids:

  ```sql
  SELECT peer, count(*) AS applied_batches, max(applied_at) AS latest
  FROM hs_applied_batch GROUP BY peer ORDER BY peer;
  ```

- Look for conflicts surfaced by the restored data:

  ```sql
  SELECT table_name, decision, count(*)
  FROM hs_conflict_log
  GROUP BY table_name, decision ORDER BY table_name, decision;
  ```

- Metrics (spec section 10): `hubsync_peer_last_seen_timestamp{peer}` advances for every active spoke; `hubsync_peer_lag_seconds{peer,channel}` drains; `hubsync_peer_backlog_rows{peer,channel}` drains; `hubsync_batches_total{channel,direction,result}` shows `duplicate` results without sustained `failed`; `hubsync_clock_skew_seconds{peer}` stays within 2 s on nodes using LWW tables; `hubsync_commit_ticket_waiters` stays low; `hubsync_default_partition_rows` is 0.

- Compare hub and spoke rows/checksums with `hubsync admin verify --table T --node N --hub-dsn HUB_DSN --node-dsn NODE_DSN` (or set `HUBSYNC_VERIFY_HUB_DSN` / `HUBSYNC_VERIFY_NODE_DSN`). Repeat `--table` for more tables; optional flags are `--ranges`, `--where` and `--json`. Exit codes: 0 all equal, 3 differences found, 1 error. A freshly restored hub may have gaps until rewound spokes re-push and loads complete; verify after the reconnects settle.

- Check outbox partition health after the restore; the janitor runs every 5 minutes and creates partitions up to 3 days ahead, dropping days only under the purge rule (spec sections 5, 10):

  ```sql
  SELECT count(*) AS default_txn_rows FROM hs_txn_default;
  SELECT count(*) AS default_outbox_rows FROM hs_outbox_default;
  ```

## Rollback and failure modes

- **Spokes acked data the hub lost:** that is the expected case; run `rewind` for hub-origin cursors, and `backfill --table T` on each spoke for spoke-owned rows the restored hub lacks (or use `reload` for a full hub-owned snapshot load). Duplicates are harmless (spec sections 9, 10).
- **Hub has data spokes did not ack:** normal resend behavior; the sender retains the unacked batch and resends the same commit-number range (spec section 5).
- **Spoke stayed offline past `max_outbox_age`:** the hub sets it to `needs_load` and excludes it from purge minimums, so it must run an initial load when it returns (spec sections 5, 9). Use `admin node reload --node N` if needed.
- **Load interrupted:** the node stays `loading`; the next `/hello` restarts the load from the snapshot step. During a load the hub holds a snapshot transaction open, which holds back vacuum and partition drops but not sync; `max_concurrent_loads` defaults to 2 (spec section 9).
- **Commit-number gap after promotion:** possible and harmless; gaps from aborted/rolled-back transactions are harmless by design (spec sections 5, 10).
- **Restore to a much older point:** plan for re-pushed data and duplicates; do not delete batches, `hs_applied_batch` rows or partitions to "clean up" (spec sections 8, 10).
- **Do not invent flags:** `rewind` takes `--node N --to RFC3339`; `node reload` takes `--node N`. Any other flag is not defined by the CLI help or the spec sections 9 and 10.
