# Glossary

Hubsync vocabulary, grouped by where it appears. Definitions follow the
normative wording in [`spec.md`](spec.md) (section references in each row);
where the code adds a concrete field or file, it is linked.

## Nodes and topology

| Term | Meaning | Source |
| --- | --- | --- |
| **Node** | One PostgreSQL database plus its Hubsync process, identified by `node_id` such as `hub` or `store-017`. The hub's `node_id` is always `hub`; spoke ids must differ from it. | spec §1, §10; `hs_node` |
| **Node group** | The role shared by nodes: `hub` or `store`. | spec §1, §3; `hs_node.node_group` |
| **Hub** | The HTTP server role that all spokes call; runs stateless processes in front of one PostgreSQL primary and routes/relays traffic across groups. | spec §2, §10; `cmd/hubsync/hub.go`, `internal/hub/` |
| **Spoke (agent)** | A store/branch node running the `agent` role. It needs only outbound HTTPS to the hub and initiates every connection. | spec §2; `cmd/hubsync/agent.go`, `internal/agent/` |
| **Origin** | The `node_id` where a change was first captured. It never changes during relay. | spec §1, §3; `hs_outbox.origin`, `hs_txn` |
| **Owner / ownership** | The node group allowed to write a given table or row range, enforced by database privileges rather than convention. `hubsync admin ownership check` lists disagreements. | spec §1, §6; `internal/admin/ownership.go` |
| **Relay** | The hub re-captures an incoming `store->store` change into its own outbox with the original `origin` so other spokes receive it; the router never sends a row back to its origin. | spec §1, §6, §8; `internal/apply/relay.go` |

## Capture and ordering

| Term | Meaning | Source |
| --- | --- | --- |
| **Outbox** | Per-node table `hs_outbox` where triggers record row changes as `(origin, table_name, op, pk, row_data)` rows, partitioned by UTC day. | spec §1, §3, §4 |
| **Capture mode (row / statement)** | Per-table mode in `hs_table.capture_mode`: `row` uses one generic per-row trigger; `statement` uses generated per-table triggers with transition tables and is meant for bulk tables. Both produce the same outbox content apart from row order inside a statement. | spec §4; `internal/capture/gen.go`, `migrations/00003_capture_functions.sql` |
| **Registration (`hs_register`)** | The capture function called by every trigger to enforce `max_txn_rows`, enforce the cross-channel policy, record row and captured-image byte counts, and insert the transaction's `hs_txn` row once per channel. | spec §4; `migrations/00003_capture_functions.sql`, `migrations/00012_hs_txn_bytes.sql` |
| **Commit ticket / commit number (`commit_no`)** | The mechanism that assigns each capturing transaction a number in true commit order at commit time, under a per-node advisory lock, from `hs_commit_seq`. A deferred constraint trigger `hs_commit_ticket` on `hs_txn` implements it. | spec §5; `migrations/00003_capture_functions.sql` |
| **Cut / cutter** | The sending-side operation that selects whole transactions in commit-number order into a batch (`Next`), streams its content (`Stream`), marks it sent, and handles ack/fail. | spec §5; `internal/outbox/cutter.go`, `sql/outbox_*.sql` |
| **Batch** | An ordered slice of outbox rows for one peer and channel, containing whole transactions only. Identified by `batch_id` (UUIDv7) and a commit-number range `(from_no, to_no]` stored in `hs_batch`; the rows themselves are not stored in `hs_batch`. | spec §1, §3, §5, §7 |
| **Stop-and-wait** | At most one unacknowledged batch per peer and channel, enforced by the unique partial index `hs_batch_one_open`; different channels run in parallel. | spec §3, §5 |
| **Cursor** | Sending-side per-peer, per-channel position in `hs_cursor`; `acked_no` says every transaction with `commit_no <= acked_no` is acknowledged and only moves forward after an ack. | spec §1, §3, §5 |
| **Ack** | `Ack(batch_id)` marks a batch `acked` and advances the cursor's `acked_no = to_no` in one transaction. For pulls the agent reports the outcome via `POST /v1/ack`. | spec §5, §7; `internal/outbox/cutter.go`, `internal/hub/pull.go` |
| **Resend** | Returning an unacknowledged batch unchanged: the stored commit-number range is re-queried so the same `batch_id` returns the same rows. | spec §5; T-BATCH-1 |
| **Purge rule** | The conditions under which the janitor detaches and drops a daily outbox/txn partition: day at least one full day past (UTC), no open transaction started before its end, and every transaction in it acked by every store peer holding the purge floor for its channel (`active` store nodes, plus `disabled` and `blocked` store nodes still online within `max_outbox_age`). | spec §5; `internal/janitor/purge.go` |

## Channels, routes and configuration

| Term | Meaning | Source |
| --- | --- | --- |
| **Channel** | An ordering/priority/worker unit in `hs_channel` with its own cursor, `max_rows`, `max_bytes` and `reserved_workers`; each synced table belongs to exactly one channel, and order is guaranteed only inside a channel. | spec §1, §3, §6 |
| **Route** | A rule `(table_name, from_group, to_group, filter_expr, lww)` in `hs_route`; a row is sent to target `T` when an enabled route matches its table, `origin <> T`, and the filter passes. | spec §6 |
| **Flow** | The direction of a route in `sync.yaml`: `store->hub`, `hub->store` or `store->store`. `store->store` means hub relay and requires `store->hub`; filters are allowed only on flows into stores. | spec §6; `internal/syncconf/` |
| **Filter expression** | SQL boolean over `o.row_data`, `o.pk`, `o.op` and bound `:target` (the target node id), for example `o.row_data->>'store_id' = :target`. Columns used must be immutable after insert. | spec §3, §6 |
| **Sync config (`sync.yaml`)** | The declarative YAML file kept in git listing channels, tables and routes; applied to the hub with `admin plan -f` / `admin apply -f`. Channels, tables and routes live in the hub database, not in process YAML. | spec §6, §10; `deploy/sync.yaml`; `internal/syncconf/` |
| **`config_version`** | Counter in hub `hs_meta` bumped by one when `admin apply` changes something (a no-op apply leaves it unchanged; node registration does not bump it); agents report their version in `/v1/hello` and fetch `/v1/config` when behind. | spec §6; `internal/hub/config.go`, `internal/agent/config.go` |
| **`schema_version`** | Goose schema version set in `hs_meta` after migrations run (and at node start) and reported in `/v1/hello`; used to spot schema drift between nodes. | spec §3, §10; `internal/db/migrate.go` |

## Apply, conflicts and resync

| Term | Meaning | Source |
| --- | --- | --- |
| **Applier** | The component that streams a received batch into staging (`COPY`), collapses changes per key (fast path) or replays rows in order (sequential path), applies it in one transaction, records `hs_applied_batch`, and on the hub performs relay. | spec §1, §8; `internal/apply/` |
| **`hs_applied_batch`** | Receiver-side table keyed by `(peer, batch_id)`, written in the same transaction as the data changes so a duplicate batch rolls back and is answered `duplicate`. | spec §3, §8; `sql/apply_insert_applied.sql` |
| **Fast path** | Apply strategy for a table: take only the last change per primary key (latest commit number, then latest `seq`) and apply set-based with `ON CONFLICT`/delete statements. | spec §8; `internal/apply/fastpath.go` |
| **Sequential path** | Replays rows one statement per row in commit-number and `seq` order. Used for tables with a secondary unique constraint, unique index (including partial) or exclusion constraint and as an automatic fallback when the fast path raises `unique_violation` or `exclusion_violation`. | spec §8; `internal/apply/apply.go` |
| **Last-write-wins (LWW)** | Conflict rule for shared tables whose route has `lww = true`: incoming row replaces the local row only if `(incoming.updated_at, incoming.updated_by) > (local.updated_at, local.updated_by)`, comparing `updated_by` as text. | spec §8; `internal/apply/lww.go` |
| **`hs_touch()`** | `BEFORE INSERT OR UPDATE` trigger for shared tables that sets `updated_at = clock_timestamp()` and `updated_by = current_setting('hubsync.node_id')`, and does nothing while `hubsync.applying = on`. | spec §8; `internal/capture/touch.go`, `sql/capture_touch_create_upsert.sql` |
| **Conflict log (`hs_conflict_log`)** | Table recording each differing LWW row with both versions and the decision (`incoming_won` or `local_won`); losing writes are never silent. Operators inspect it with `admin conflicts list\|show` and accept a losing incoming row with `admin conflicts accept ID`, which re-emits it with a fresh version and records the operator. | spec §3, §8 |
| **Soft delete** | On LWW tables, setting `deleted_at` instead of a hard `DELETE`; a hard delete on an LWW table fails the batch as `apply_failed`. | spec §3, §8 |
| **Dead letter (`hs_dead_letter`)** | Storage for whole transactions that fail when `on_row_error = dead_letter`; a transaction is never partly applied. Admin commands `admin deadletter list` / `show` inspect it, `replay ID` re-applies it through the normal path, and `discard ID` records the operator and leaves it unapplied. | spec §3, §8; `internal/apply/deadletter.go`, `internal/admin/batch.go` |
| **Backfill** | `hubsync admin backfill --table T`, run on the local node, re-emits every current row of `T` as `I` outbox rows, 5,000 rows per transaction, registered with `hs_register` at the table's channel priority. | spec §9; `internal/admin/backfill.go` |
| **Snapshot load** | Hub-to-spoke initial load: the agent drains the loaded tables' channels to a fixed cutoff, locks the tables with a 2 s lock timeout, drains again to a new fixed cutoff, then the hub exports one `REPEATABLE READ` snapshot, reads `K = max(commit_no)` per hub-to-store channel in that snapshot, streams each table, and sets the spoke's cursors to `acked_no = K` when the load finishes, leaving no gap or overlap. The agent pool needs at least 2 connections and a local `hs_node` row; a conflicting lock fails retryably (`55P03`), and `admin node reload --skip-outbox-drain` skips the drain for a stuck local outbox until the load finish consumes the override. | spec §7, §9; `internal/hub/load.go`, `internal/agent/load.go` |
| **`needs_load`, `loading`, `active`, `blocked`, `disabled`** | Node status values in `hs_node.status`. `needs_load`/`loading` nodes do not pull batches and leave only through a completed load, but may push pending local outbox batches so a loader can drain them before its snapshot. A peer that fails past `max_attempts` is `blocked` for that channel; an `active`/`loading` node offline past `max_outbox_age` is set `needs_load`, while a `blocked`/`disabled` node keeps its status and leaves the purge floor by age (a later unblock or resume with a stale cursor is forced to load). | spec §3, §5, §8, §9; `hs_node` |
| **Rewind** | `hubsync admin rewind`: on the hub (`--node N --to TS`) moves a spoke's sending cursor back so hub changes are re-sent; on a spoke's own database (`--local --to TS`) moves the spoke's push cursor so it re-pushes; uses `hs_txn.started_at`. | spec §9, §10; `internal/admin/rewind.go`, `rewind_local.go` |
| **Verify** | `hubsync admin verify --table T --node N`: compares row counts and per-key-range checksums between hub and spoke. Exit codes: 0 equal, 3 differences, 1 error. | spec §9; `internal/verify/` |

## Operations and transport

| Term | Meaning | Source |
| --- | --- | --- |
| **Token** | Random 256-bit node API token, sent as `Authorization: Bearer <token>` with `X-Node-Id`; the hub stores only its SHA-256 in `hs_node.token_hash`. On spokes it lives in a mode `0400` file. | spec §7, §10; `internal/auth/` |
| **`token_grace`** | Window (default 24 h) during which the previous token remains valid after `admin node token rotate`; `--grace 0` revokes it immediately. | spec §7, §10; `internal/admin/token.go`, `docs/security.md` |
| **Batch wire format** | NDJSON over HTTPS with zstd or gzip: one header line with `batch_id`, `node`, `channel`, `schema_version`, `from_no`, `to_no`, `txn_count`, `row_count`, then one line per outbox row. Values stay JSON text; numbers are never decoded to `float64`. | spec §7; `internal/wire/codec.go`, `internal/wire/types.go` |
| **Error envelope** | JSON `{"error":{"code":"...","message":"...","retry_after_s":30}}`; protocol sentinel errors map to HTTP status codes in exactly one place. | spec §7, §11; `internal/wire/errors.go` |
| **Hello / telemetry** | `POST /v1/hello` is the agent heartbeat and handshake; it may carry an optional `telemetry` object of agent gauges (D-027), which the hub stores per node in `hs_meta` key `telemetry:<node_id>`. | spec §7; `internal/hub/hello.go`, `internal/agent/telemetry.go` |
| **Janitor** | Background job on every node that creates partitions up to 3 days ahead, repairs DEFAULT partitions, purges eligible days, deletes old `hs_batch`/`hs_applied_batch` rows, and marks `active`/`loading` offline peers `needs_load` (blocked/disabled peers keep their status and leave the purge floor by age). | spec §5, §10; `internal/janitor/` |
| **`max_outbox_age`** | Hub setting (default `168h`, at least `24h`). A peer offline longer than this leaves the purge minimum so one dead spoke cannot grow the outbox without bound: `active`/`loading` nodes are marked `needs_load`, while `blocked`/`disabled` nodes keep their status and leave the floor by age. | spec §3, §5, §10; `docs/spec.md` §10 config |
| **`max_txn_rows`** | Database-level limit (default 500,000) on rows one transaction may capture; exceeding it raises before commit. Set by `hubsync admin init`. | spec §3, §4, §10 |
| **`max_rows` / `max_bytes`** | Soft per-channel batch limits in `hs_channel`; `max_bytes` compares an estimate in `hs_txn.byte_count`: the in-memory `pg_column_size` of captured row images before the fidelity merge (old plus new image for a key change), not compressed or wire batch size. A batch always takes at least one transaction, however large. | spec §3, §5 |
| **`max_attempts`** | Retry limit before a batch becomes `failed` and the peer blocked for that channel; default 10. | spec §5, §8, §10 |
| **Web console** | Browser UI served by the hub on the admin listener under `/console/` (or `hub.console.listen`), with first-run generated credentials, forced password change and `hubsync admin console reset-password`. | spec §10; `internal/console/`, `docs/security.md`, runbook [`console.md`](runbooks/console.md) |
