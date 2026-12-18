# Add a spoke

## Purpose

Register a new store node on the hub, deliver its API token as a mode `0400` file, configure the agent, let the first `/hello` run the snapshot load, and confirm the spoke is active and following live changes.

## Preconditions

- Hub is running, migrated, and configured (`hubsync hub`; spec sections 2, 10).
- The spoke Postgres database exists, is reachable, and the `hubsync` role has the privileges required by spec sections 6 and 10.
- The spoke `node_id` is not `hub` (spec section 10).
- The current `sync.yaml` already declares the channels, tables and routes the spoke needs (`hubsync admin plan -f sync.yaml`; spec section 6).
- You have a secure way to place the token on the spoke host.

## Status

Status: `hubsync admin init` — implemented; `hubsync admin node register` — implemented (`--node`, `--group`, `--token-file`); `hubsync admin node reload` — implemented; `hubsync admin backfill` — implemented; `hubsync admin plan -f` / `admin apply -f` — implemented; `hubsync admin verify` — implemented; `hubsync admin node token rotate` — implemented (`--node`, `--grace`, `--token-file`; `admin node token show` reports the previous token's grace window); `hubsync agent` — implemented.

The spec names `admin node register` at the CLI level but does not define its flags; `--node`, `--group` and `--token-file` are the flags exposed by the current binary (see `hubsync admin node register --help`).

## Steps

1. On the hub, register the new node and write the issued token directly to a secret file:

   ```sh
   umask 077
   hubsync admin node register --node store-017 --group store > /etc/hubsync/token
   chmod 0400 /etc/hubsync/token
   ```

   To register an existing token instead, pass it from a file (mode `0400`) with `--token-file`; its flags are not defined in the spec beyond the CLI.

2. Copy the token file to the spoke host with mode `0400` (spec section 10: tokens are file-mounted, mode `0400`).

3. On the spoke, write the agent configuration from spec section 10: `node_id: store-017`, `role: agent`, `database_url`, `agent.hub_url`, `agent.token_file`, optional `agent.tls_ca_file`, `poll_interval`, `max_parallel_channels`, `max_attempts`. See `deploy/config/store1.yaml` for the shape used by the Compose stack. TLS is never disabled for the agent connection (spec section 10).

4. Initialise the local node database (sets database-level settings and registers the local node; spec section 4):

   ```sh
   hubsync admin init
   ```

5. Start the agent process next to the store Postgres:

   ```sh
   hubsync agent --config /etc/hubsync/config.yaml
   ```

6. Watch the first `/hello`. The hub answers `reload_required`, sets the node to `loading`, opens one `REPEATABLE READ` snapshot, streams each hub-to-store table, and the agent truncates and loads hub-owned tables in one transaction with `hubsync.applying = on`. Before taking the snapshot the agent drains any pending local outbox batches for the loaded tables (including store-to-store shared tables) in two bounded steps (before locking, then under table locks to a fixed commit cutoff), so a reload never discards local writes or chases a channel shared with continuously written `store->hub`-only tables. The hub then creates `hs_cursor` rows with `acked_no = K` per channel and sets the node `active` (spec section 9). Large loads are best scheduled off-peak (`max_concurrent_loads` defaults to 2; an open snapshot holds back vacuum and partition drops, not sync).

7. On the spoke, emit existing spoke-owned rows for each hub-bound table so they reach the hub through the normal path. Run once per table (5,000 rows per transaction, at the table's channel priority; spec section 9):

   ```sh
   hubsync admin backfill --table public.sale
   hubsync admin backfill --table public.stocktake_line
   ```

## Verification

- On the hub, confirm the node and cursors:

  ```sql
  SELECT node_id, node_group, status, last_seen, schema_version
  FROM hs_node WHERE node_id = 'store-017';
  SELECT peer, channel, acked_no, updated_at
  FROM hs_cursor WHERE peer = 'store-017' ORDER BY channel;
  SELECT table_name, channel, capture_mode FROM hs_table ORDER BY table_name;
  SELECT channel, priority, reserved_workers, enabled FROM hs_channel ORDER BY priority;
  ```

  Expect `hs_node.status = 'active'` and `last_seen` advancing. `hs_cursor` rows exist for each hub-to-store channel.

- On the hub, check the configuration version reported to agents:

  ```sql
  SELECT key, value FROM hs_meta WHERE key IN ('config_version', 'schema_version');
  ```

- Check the token file mode on the spoke: `stat -c '%a' /etc/hubsync/token` must print `400`.

- Metrics: `hubsync_peer_last_seen_timestamp{peer="store-017"}` is recent; `hubsync_peer_backlog_rows{peer="store-017",channel}` drains to 0; `hubsync_peer_lag_seconds{peer="store-017",channel}` (hub-to-store outbox) and `hubsync_peer_reported_lag_seconds{peer="store-017",channel}` (store-to-hub, reported by the spoke in `/v1/hello`) stay low; `hubsync_outbox_partitions` is populated; watch `hubsync_batches_total{channel,direction,result}` (spec section 10; see `docs/runbooks/alerts.md` for the `direction` values) for applied batches.

- Compare nodes with `hubsync admin verify --table T --node store-017 --hub-dsn HUB_DSN --node-dsn NODE_DSN` (or set `HUBSYNC_VERIFY_HUB_DSN` and `HUBSYNC_VERIFY_NODE_DSN`). Repeat `--table` for more tables; optional flags are `--ranges`, `--where` and `--json`. Exit codes: 0 all equal, 3 differences found, 1 error.

## Rollback and failure modes

- **Load interrupted:** the node stays `loading`; the next `/hello` restarts the load from the snapshot step (spec section 9). Force another attempt with `hubsync admin node reload --node store-017`.
- **`401 unauthorized`:** token or `node_id` mismatch. Check the token file contents, file mode `0400`, `agent.token_file`, and that the hub's `hs_node` row matches. The agent backs off 5 minutes (spec section 7).
- **`403 node_blocked`:** the node is disabled or blocked. The agent stops syncing and retries `/hello` every 5 minutes; inspect `hs_node.status` on the hub (spec sections 7, 10).
- **Token leaked:** rotate it on the hub with `hubsync admin node token rotate --node store-017` (implemented; `--grace` defaults to `hub.token_grace`, 24 h, `--grace 0` revokes the old token immediately, and `--token-file PATH` preflights the destination, then atomically writes the new token with mode `0400`, preserving symlinks and existing owner/group, and prints only the path; the old token remains valid for the grace window; spec sections 7, 10), then replace the spoke token file with mode `0400`.
- **Wrong config or sync.yaml:** do not edit `hs_*` tables by hand. Fix `sync.yaml`, plan and apply it on the hub (spec section 6; runbook `sync-config.md`).
- **Spoke data is incomplete or wrong:** do not delete hub control rows to force a reload; use `admin node reload` / `admin rewind` per spec section 9 and escalate.
