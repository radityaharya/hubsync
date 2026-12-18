# Spoke replacement

## Purpose

Replace a store host or restore a spoke from backup: ensure the restored spoke reloads hub-owned tables, rotate the node token safely with `token_grace`, and decommission the old node without editing control tables by hand.

## Preconditions

- You know whether the replacement keeps the same `node_id` or introduces a new one. A spoke `node_id` must differ from `hub` (spec section 10).
- The new/restored host has the spoke Postgres database, a valid `hubsync` role, the agent configuration (spec section 10) and a way to receive the token file with mode `0400`.
- The hub is running and you can reach the hub database/admin CLI.
- For a restored spoke from backup, you know that backup may be older than the hub's view (the agent's local database can be stale).

## Status

Status: `hubsync admin node register` — implemented (`--node`, `--group`, `--token-file`); `hubsync admin node reload` — implemented; `hubsync admin verify` — implemented; `hubsync admin node token rotate` — implemented (`--node`, `--grace`, `--token-file`; `admin node token show` reports the previous token's grace window); `hubsync agent` — implemented.

The spec names `admin node token rotate --node N` but does not define its flags; the current binary adds `--grace` (default `hub.token_grace`, 24 h; `0` revokes the previous token immediately) and `--token-file` (write the new token to a mode `0400` file and print only the path; otherwise the token is printed once to stdout), plus `admin node token show --node N` (see `hubsync admin node token --help`). The spec does not define a decommission/remove/disable command for a node; see spec sections 7, 9 and 13.

## Steps

1. **Restored spoke from backup (same `node_id`).** Restore the spoke's Postgres from its backup, write the agent configuration, and ensure the token file is present with mode `0400`. On the hub, force a reload so the next `/hello` triggers the snapshot load (spec section 10: "A spoke restored from backup must run `hubsync admin node reload --node N`"):

   ```sh
   hubsync admin node reload --node store-017
   ```

   The node enters `needs_load`, the agent's `/hello` gets `reload_required`, the hub sets it to `loading`, and before taking its snapshot the agent drains the loaded tables' pending local outbox batches to bounded cutoffs before and under its `ACCESS EXCLUSIVE` table locks (with a 2 s lock timeout). The hub then streams each hub-to-store table from one `REPEATABLE READ` snapshot, and the agent truncates the locked hub-owned tables and loads them in one transaction with `hubsync.applying = on` (spec section 9). Existing spoke-owned rows remain local and reach the hub through the normal path or `admin backfill --table T` (spec section 9).

2. **Start the replacement agent** on the spoke host:

   ```sh
   hubsync agent --config /etc/hubsync/config.yaml
   ```

   Ensure only the intended agent runs for that `node_id`; stop the old agent on the failed host first.

3. **Fresh replacement with a new `node_id`.** Prepare the new host as in runbook `add-a-spoke.md`: on the hub register the node and write the issued token to a mode `0400` file:

   ```sh
   umask 077
   hubsync admin node register --node store-018 --group store > /etc/hubsync/token
   chmod 0400 /etc/hubsync/token
   ```

   The `--node`, `--group` and `--token-file` flags are not defined in the spec beyond the CLI description. Then run the first `/hello` snapshot load; this is also the path if you choose a new node id instead of reloading a restored node.

4. **Rotate the token** for a node whose token may have been exposed or whose old host is being retired. On the hub (spec section 7; `hubsync admin node token rotate` is implemented with `--node`, `--grace` and `--token-file`):

   ```sh
   hubsync admin node token rotate --node store-017
   # or write the new token straight to a mode 0400 file:
   hubsync admin node token rotate --node store-017 --token-file /tmp/store-017.token
   ```

   The old token stays valid for `token_grace` (default 24 h; spec sections 7, 10); use `--grace 0` to revoke it immediately, for example after a leak. Without `--token-file` the new token is printed once to stdout; with `--token-file PATH` it is written to that path with mode `0400` and only the path is printed. The destination is preflighted before the hash rotates: a symlink is kept and its target updated, atomic sibling replacement needs write permission on the target's directory (otherwise an existing file owned by you is rewritten in place), the existing owner/group is preserved, and a file owned by another user or an unwritable destination fails before the database changes. The token is never logged. Deliver the new token to `/etc/hubsync/token` on the spoke host with mode `0400`, then restart the agent so it reads `agent.token_file`.

   Verify file permissions: `stat -c '%a' /etc/hubsync/token` must print `400`.

5. **Decommission the old node.** Stop the old `hubsync agent` process and remove its token file from the old host. On the hub, confirm the old `hs_node` row stops advancing in `last_seen`. There is no node remove/disable/decommission command in the spec today (see spec sections 7, 9, 13); do not delete or hand-edit `hs_node` rows. Record this as an open question and escalate if the old node row must be removed.

6. **If the old host is being kept as a replacement for a different node:** stop its agent, remove its token file, and rotate the token if reuse is not intended. A stopped agent simply retries `/hello` with backoff while running; stopping the process ends that loop.

## Verification

- On the hub, confirm the node state, cursors and recent activity:

  ```sql
  SELECT node_id, node_group, status, last_seen, schema_version
  FROM hs_node ORDER BY node_id;
  SELECT peer, channel, acked_no, updated_at
  FROM hs_cursor WHERE peer = 'store-017' ORDER BY channel;
  SELECT batch_id, peer, channel, status, attempts, last_error, created_at
  FROM hs_batch WHERE peer = 'store-017' ORDER BY created_at DESC LIMIT 10;
  ```

  The restored node should progress `needs_load` → `loading` → `active` with `last_seen` advancing; no batch should stay `failed` without explanation.

- Metrics: `hubsync_peer_last_seen_timestamp{peer="store-017"}` is recent; `hubsync_peer_lag_seconds{peer,channel}` (hub-to-store outbox), `hubsync_peer_reported_lag_seconds{peer,channel}` (store-to-hub, reported by the spoke) and `hubsync_peer_backlog_rows{peer,channel}` drain after the load; `hubsync_batches_total{channel,direction,result}` shows applied/duplicate traffic (spec section 10; label meanings in `docs/runbooks/alerts.md`); `hubsync_clock_skew_seconds{peer="store-017"}` within 2 s on LWW traffic; `hubsync_default_partition_rows` stays 0.

- Token checks: `stat -c '%a' /etc/hubsync/token` is `400` on the spoke; hub `hs_node.token_hash` is non-null for the node (the hub stores only the SHA-256; spec sections 7, 10). Do not print the token into logs or tickets.

- Compare nodes with `hubsync admin verify --table T --node store-017 --hub-dsn HUB_DSN --node-dsn NODE_DSN` (or set `HUBSYNC_VERIFY_HUB_DSN` / `HUBSYNC_VERIFY_NODE_DSN`). Repeat `--table` for more tables; optional flags are `--ranges`, `--where` and `--json`. Exit codes: 0 all equal, 3 differences found, 1 error.

- Check materialised/dead-lettered results if the replacement used retries: inspect `hs_dead_letter` and `hs_conflict_log` via SQL as needed (spec sections 3, 8).

## Rollback and failure modes

- **Forgot `node reload` after restoring a spoke from backup:** the restored spoke has stale data relative to the hub; run `hubsync admin node reload --node N` and let the snapshot load complete (spec section 10).
- **Load interrupted:** the node stays `loading`; the next `/hello` restarts the load from the snapshot step (spec section 9). Do not delete control rows to force a reload.
- **Token rotated on the hub before the spoke has the new file:** the old token remains valid for `token_grace` (default 24 h), so the agent keeps working during the window. Update the spoke token file and restart the agent before grace expires (spec sections 7, 10).
- **Old token leaked:** rotate immediately with `hubsync admin node token rotate --node N --grace 0` (implemented; `--grace 0` revokes the old token immediately); do not wait for grace to expire (spec sections 7, 10).
- **Old node decommission gap:** the spec defines no node delete/disable command; keep the token file removed and the agent stopped, do not edit `hs_node` by hand, and escalate the requirement as a spec question.
- **Agent `401 unauthorized`:** token or node id mismatch; check the mode `0400` file, `agent.token_file`, and the hub `hs_node` row; the agent backs off 5 minutes (spec section 7).
- **No extra flags:** use only flags shown in spec sections 7 and 9/10 or the current CLI help (`admin node register` flags are not spelled out in the spec).
