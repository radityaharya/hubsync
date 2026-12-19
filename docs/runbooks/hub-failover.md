# Hub failover

## Purpose

Fail over the hub PostgreSQL from a primary to a streaming-replication standby when the primary is lost (crash, kill, host failure), without touching the spokes, and verify that unchanged agents recover and converge.

## Preconditions

- Hub PostgreSQL runs a primary/standby setup with streaming replication (Patroni, a managed service, or manual `pg_basebackup` standby); there are no replication slots to recreate after failover (spec section 10 "High availability and backup").
- Hub processes are stateless and run two or more instances behind a load balancer; all state is in the hub PostgreSQL (spec sections 2, 10).
- The standby is streaming and caught up enough for the data you care about. With asynchronous replication, hub-origin transactions committed on the old primary after the standby's last replayed LSN are lost; spoke-origin writes are retained unacked in the spoke outbox and re-pushed after the hub returns (spec sections 5, 7, 10). Use synchronous replication if the deployment cannot tolerate losing the last hub-origin commits.
- You can reach the standby database and the hub/agent configuration and TLS files; you can restart the hub processes.
- Spokes may keep running: agents retry with backoff (`503 unavailable`, connection errors) and `hs_applied_batch` absorbs duplicate batch ids (spec sections 7, 8).

## Status

Status: `hubsync hub` — implemented; `hubsync admin batch list` — implemented; `hubsync admin verify` — implemented; `hubsync admin node reload` — implemented; `hubsync admin rewind` — implemented. Promotion is a PostgreSQL operation (`pg_ctl promote` or `SELECT pg_promote()`), not a `hubsync` command.

## Steps

1. Confirm the primary is really down (or stop it if you are failing over deliberately). In the automated HA test the exact command is:

   ```sh
   docker kill hubsync-ha-29930-primary
   ```

2. Promote the standby. Either run on the standby server:

   ```sh
   pg_ctl promote -D /var/lib/postgresql/data
   ```

   or from a database connection to the standby:

   ```sql
   SELECT pg_promote(wait => true, wait_seconds => 120);
   ```

   Verify it is no longer in recovery and accepts writes:

   ```sql
   SELECT pg_is_in_recovery();   -- must return f
   ```

   `hs_commit_seq` is replicated with the database. After promotion a gap in commit numbers is possible and harmless. With asynchronous replication the promoted standby can also hand out numbers below ones a spoke already applied; the first hub that starts on the new WAL timeline detects it (`hs_meta.hub_timeline`), logs `database is on a new WAL timeline`, and moves every send cursor to a new epoch so spokes accept the re-numbered ranges (spec sections 8 and 10). Rows a spoke acked but the standby never received still need `rewind` as described in step 5.

3. Re-point every hub process at the promoted standby by changing `database_url` in the hub config (or `HUBSYNC_DATABASE_URL`) to the new primary DSN, and start the stateless hub processes. In the HA test the hub is an in-process server restarted on the standby DSN at the same listener address:

   ```sh
   hubsync hub --config /etc/hubsync/config.yaml
   ```

   Run two or more hub processes behind the load balancer as normal. On startup the hub runs migrations (idempotent) and ensures the `hub` row in `hs_node`.

4. Do not reconfigure the agents. Keep the same `agent.hub_url` (load balancer address) and token; agents detect the gap, retry `/hello` with backoff, resume channel workers when `/hello` returns active, and re-push every batch that was not acked by the old primary. Expect duplicate batch ids for batches whose apply committed just before the crash; the hub replies `duplicate` and change is idempotent (spec sections 7, 8).

5. If the hub was recovered from a backup rather than a live standby, follow `hub-restore.md` instead: spokes that may have acked data the hub lost need `hubsync admin rewind --node N --to TS` or a reload.

## Verification

- Check every spoke reconnects (`last_seen` advancing) and no node is left blocked or loading:

  ```sql
  SELECT node_id, node_group, status, last_seen
  FROM hs_node ORDER BY node_id;
  SELECT peer, channel, acked_no, updated_at
  FROM hs_cursor ORDER BY peer, channel;
  ```

- Confirm no batch is stuck (ready, sent or failed) and inspect any failures:

  ```sh
  hubsync admin batch list
  hubsync admin batch list --status failed
  ```

  or directly on the hub:

  ```sql
  SELECT batch_id, peer, channel, status, attempts, last_error, created_at
  FROM hs_batch
  WHERE status IN ('ready', 'sent', 'failed')
  ORDER BY created_at;
  ```

  Use `hubsync admin batch retry BATCH_ID` or `skip BATCH_ID --confirm` only for a genuinely blocked batch (spec section 8).

- Check applied batch ids have no duplicates and the new sequence continues after any gap:

  ```sql
  SELECT peer, count(*) AS applied_batches, max(applied_at) AS latest
  FROM hs_applied_batch GROUP BY peer ORDER BY peer;
  SELECT last_value, is_called FROM hs_commit_seq;
  SELECT channel, count(*), min(commit_no), max(commit_no)
  FROM hs_txn WHERE commit_no IS NOT NULL GROUP BY channel ORDER BY channel;
  ```

- Compare hub and spoke rows/checksums with `hubsync admin verify --table T --node N --hub-dsn HUB_DSN --node-dsn NODE_DSN` (or set `HUBSYNC_VERIFY_HUB_DSN` / `HUBSYNC_VERIFY_NODE_DSN`). Repeat `--table` for every synced table; use `--where` for per-store tables. Exit codes: 0 all equal, 3 differences found, 1 error.

  ```sh
  hubsync admin verify --table public.product --node store-017 \
    --hub-dsn "$HUB_DSN" --node-dsn "$NODE_DSN"
  hubsync admin verify --table public.sale --node store-017 --where "t.site_id = 'store-017'" \
    --hub-dsn "$HUB_DSN" --node-dsn "$NODE_DSN"
  ```

- Metrics (spec section 10): `hubsync_peer_last_seen_timestamp{peer}` is recent for every active spoke; `hubsync_peer_backlog_rows`, `hubsync_peer_lag_seconds` (hub-to-store outbox) and `hubsync_peer_reported_lag_seconds` (store-to-hub, reported by spokes) drain; `hubsync_batches_total{channel,direction,result="duplicate"}` may increase during recovery without sustained `failed`; `hubsync_default_partition_rows` is 0.

- After the failover, repair the old primary with `pg_basebackup` from the new primary before returning it to service; do not re-attach it with data ahead of the new primary.

## Rollback and failure modes

- **Spoke does not reconnect:** check `hubsync_peer_last_seen_timestamp`, `hs_node.status`, and the agent log for `401 unauthorized` (token lost from the standby?) or `403 node_blocked`. Verify the hub DSN points at the promoted primary and the token hash is in `hs_node`; restore from the replicated database rather than editing tokens by hand.
- **Missing hub-origin rows after promotion:** rows committed on the old primary after the standby's last replayed LSN are lost by design with asynchronous replication (spec section 10). Re-apply the changes at the hub, use synchronous replication in future, or force spokes to reload hub-owned tables with `hubsync admin node reload --node N` after the hub data is restored.
- **Missing spoke-origin rows:** the spoke retains unacked batches; check its local `hs_batch` and outbox. If an operator skipped or rewound a node, use `admin verify` to find the difference and re-POST with `admin backfill --table T` from the spoke if needed.
- **Commit-number gap / cursor stuck at a gap:** gaps are harmless and the cursor passes them (spec sections 5, 10). If a batch is failed, use `admin batch list --status failed` and `retry`; never lower `hs_cursor.acked_no` by hand.
- **Failed batch blocks a channel:** only that channel is blocked; resolve with `admin batch retry|skip` (spec section 8) and confirm with `admin batch list`.
