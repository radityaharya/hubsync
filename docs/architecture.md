# Hubsync architecture

One-page map of Hubsync: the processes, the tables they share, how a change
travels, and what survives a crash. Citations point to the normative spec or
the code that implements it.

## Diagram

```mermaid
flowchart LR
  subgraph SpokeA["Spoke A (store-017)"]
    AApp["Application transaction"] --> ACap["Capture triggers<br/>hs_outbox + hs_txn"]
    ACap --> ADb[("Spoke Postgres<br/>app tables + hs_*")]
    AAgent["Agent: hello, config,<br/>cutter, push, pull, applier, janitor"]
    ADb <--> AAgent
  end

  subgraph Hub["Hub process(es): stateless, behind a load balancer"]
    HHttp["HTTPS /v1<br/>hello, config, push, pull, ack, load"]
    HRouter["Router: channel + target predicate"]
    HApply["Applier (stages, collapses, applies, relays)"]
    HJanitor["Janitor: partitions + purge"]
    HDb[("Hub Postgres<br/>app tables + hs_outbox, hs_txn,<br/>hs_batch, hs_cursor, hs_node, ...")]
    HHttp --> HRouter --> HDb
    HHttp --> HApply --> HDb
    HJanitor --> HDb
  end

  subgraph SpokeB["Spoke B (store-018)"]
    BAgent["Agent: pull, applier, push"]
    BDb[("Spoke Postgres<br/>app tables + hs_*")]
    BAgent --> BDb
  end

  AAgent -->|"HTTPS, per channel C:<br/>/v1/push (store -> hub)"| HHttp
  HHttp -->|"HTTPS, per channel C:<br/>/v1/pull then /v1/ack (hub -> store)"| BAgent
  HHttp -->|"HTTPS, per channel C:<br/>/v1/pull then /v1/ack"| AAgent
```

Every node runs the same `hubsync` binary as either `hub` or `agent`
(`cmd/hubsync/hub.go`, `cmd/hubsync/agent.go`; spec §2). Each node owns a local
PostgreSQL database holding the application tables plus the `hs_*` control
tables created by embedded goose migrations (`migrations/`, `internal/db/migrate.go`;
spec §3). Spokes initiate every connection to the hub; hub processes are
stateless and keep all durable state in the hub database (spec §2, §10).

## Components and rules

| Component | Runs on | What it does | Source |
| --- | --- | --- | --- |
| Capture triggers | every node, inside Postgres | Write `hs_outbox` rows and register the transaction in `hs_txn` in the same transaction as the application change. Row mode uses one generic per-row trigger; statement mode uses generated per-table triggers with transition tables. | `migrations/00003_capture_functions.sql`, `internal/capture/gen.go`, `internal/admin/capture.go`; spec §4 |
| Commit ticket | every node, inside Postgres | A deferred constraint trigger on `hs_txn` takes a per-node advisory lock and assigns a `commit_no` from `hs_commit_seq` at commit time. | `migrations/00003_capture_functions.sql` (`hs_commit_ticket`); spec §5 |
| Outbox reader / cutter | every node | Cuts whole-transaction batches per peer and channel in commit-number order; stores the commit-number range in `hs_batch`; streams batch content deterministically so resends return the same rows. | `internal/outbox/cutter.go`, `sql/outbox_*.sql`; spec §5 |
| Router | hub | Evaluates enabled routes for the target node, excludes the row's `origin`, and applies the route filter. The predicate is built per channel/target group and cached by `config_version`. | `internal/route/predicate.go`, `internal/route/router.go`; spec §6 |
| Sender / receiver | hub and agent | Streams NDJSON (zstd or gzip) over HTTPS; batch header plus rows; `hs_batch` holds the range, never the rows. | `internal/wire/`, `internal/hub/push.go`, `internal/hub/pull.go`, `internal/agent/push.go`, `internal/agent/pull.go`; spec §5, §7 |
| Applier | every node | Streams a batch into a staging table with `COPY`, collapses to the last change per key, applies set-based with a sequential fallback, writes `hs_applied_batch` in the same transaction, and on the hub relays `store->store` rows into the hub outbox with the original `origin`. | `internal/apply/apply.go`, `internal/apply/fastpath.go`, `internal/apply/lww.go`, `internal/apply/relay.go`; spec §8 |
| Loader | hub and agent | Snapshot load for hub-to-store tables, `admin backfill` for spoke-origin rows, `node reload`. | `internal/hub/load.go`, `internal/agent/load.go`, `internal/admin/backfill.go`, `internal/admin/reload.go`; spec §9 |
| Janitor | every node | Creates daily partitions ahead, repairs DEFAULT-partition rows, drops fully acked partitions under the purge rule, deletes old batch records, and marks `active`/`loading` peers offline past `max_outbox_age` as `needs_load` (blocked/disabled peers keep their status and leave the purge floor by age). | `internal/janitor/janitor.go`, `internal/janitor/purge.go`, `sql/janitor_*.sql`; spec §5, §10 |
| Console | hub | Serves `/console/` on the admin listener (or `hub.console.listen`), backed by the hub database and admin code. | `internal/console/`, `cmd/hubsync/console.go`; `docs/security.md` |

### Channels, routes and batches

- A channel is the ordering, priority and worker unit. Every synced table belongs
  to exactly one channel (`hs_table`); order is guaranteed only inside a channel
  (spec §3, §6).
- Agents push channels in priority order and run up to `max_parallel_channels`
  streams at once; the hub keeps `reserved_workers` apply workers per channel so
  a stocktake backlog cannot starve `trading` (spec §6; `internal/hub/admission.go`).
- A route is `(table_name, from_group, to_group, filter_expr, lww)`; a row is
  sent to target `T` only when an enabled route matches its table, `origin <> T`,
  and the filter passes. `store->store` means hub relay and requires
  `store->hub` (spec §6; `internal/syncconf/`).
- A batch contains whole transactions only, identified by `batch_id`, and its
  `hs_batch` row stores `(from_no, to_no]` commit numbers. Stop-and-wait is
  enforced by the unique partial index `hs_batch_one_open` on
  `hs_batch(peer, channel)` for statuses `ready`, `sent`, `failed` (spec §3,
  §5; `migrations/00001_control_tables.sql`).
- `hs_cursor` lives on the sending side. `Ack(batch_id)` marks the batch acked
  and advances `acked_no = to_no` in one transaction; `acked_no` only moves
  forward (spec §3, §5; `sql/outbox_mark_acked.sql`, `internal/outbox/cutter.go`).

## Why the commit ticket

Sequences, transaction ids and commit timestamps do not give the receiver the
origin's true commit order: a sequence cursor skips rows of open transactions
that commit later, transaction-id windows can deliver an older commit after a
newer one, and commit timestamps can tie or reorder (spec §5 "Why simpler
cursors fail").

The commit ticket is a deferred constraint trigger that fires at commit, takes
`pg_advisory_xact_lock(hashtext('hubsync.commit_ticket'))`, takes the next
number from `hs_commit_seq`, and holds the lock until the transaction ends.
PostgreSQL releases the lock only after the commit is visible, so two capturing
transactions get numbers in the order they commit. If a reader sees commit
number K, every lower non-aborted number is visible too; a transaction that
writes the same row is serialized by the row lock and therefore commits later
and gets a higher number (spec §5 "Commit ticket";
`migrations/00003_capture_functions.sql`).

## Data flow: one change from spoke A to spoke B

Using a relay table (`store->store`) such as `public.customer`:

1. An application transaction on spoke A writes the table. Capture triggers
   insert `hs_outbox` rows with `origin = store-017`, channel, table, op, primary
   key and full row image, and register the transaction in `hs_txn` with
   `hs_register()`; at commit the commit ticket assigns the next commit number
   (spec §2, §4, §5).
2. Spoke A's agent cuts batches of whole transactions of that channel in
   commit-number order (`outbox.Next` / `Stream`) and pushes them with
   `POST /v1/push`; the hub replies only after applying the batch, then the
   agent marks it acked locally (spec §2, §5, §7; `internal/agent/push.go`,
   `internal/hub/push.go`).
3. The hub applier stages the batch with `COPY`, applies it in one transaction,
   and writes `hs_applied_batch`. For tables with a `store->store` route the
   applier also copies the collapsed rows (or, for a table with a secondary
   unique or exclusion constraint, every staged row in order) into the hub's
   `hs_outbox` with the original `origin` and calls `hs_register`, so the hub
   transaction takes the hub commit ticket (spec §2, §8; `internal/apply/relay.go`).
4. The hub router builds the predicate per channel and target group, never
   sends a row back to its `origin`, and queues the hub outbox rows for each
   target spoke per channel (spec §2, §6; `internal/route/router.go`).
5. Each target agent pulls its next batch with `GET /v1/pull?channel=...`,
   applies it in one transaction, records `hs_applied_batch`, and reports the
   outcome with `POST /v1/ack`. The hub marks the batch acked and advances that
   node's cursor for that channel; if the pull returns nothing the hub answers
   `204` (spec §2, §5, §7; `internal/agent/pull.go`, `internal/hub/pull.go`).

## Failure behaviour (plain language)

| Crash or fault | What remains | What happens next | Source |
| --- | --- | --- | --- |
| Application transaction rolls back on a node | Nothing: outbox rows and `hs_txn` registration are in the same transaction as the change. | No sync traffic for that change. | spec §3 invariants, §4; T-CAP-2 |
| Origin commits, then crashes before sending | Outbox rows and `hs_txn` stay; the cursor has not advanced. | On restart the cutter selects them by commit number and sends them; nothing is lost. | spec §5; `internal/outbox/cutter.go` |
| Crash during `/push` before the hub commits | Hub staging/apply transaction rolls back; batch is still unacked on the sender. | Sender resends the same `batch_id` and commit range; receiver applies it once. | spec §5, §7, §8 |
| Hub commits the apply, then crashes before the agent sees the `200` | Hub has the data and the `hs_applied_batch` row; `hs_batch` is still open. | Retry of the same batch finds `hs_applied_batch` and replies `duplicate`; data is unchanged and the cursor advances once. | spec §8; `internal/apply/apply.go`; T-APPLY-1, T-APPLY-2 |
| Crash between a spoke's apply commit and its `/v1/ack` | The spoke has the data and `hs_applied_batch`; the hub still has the batch open. | The next `/pull` returns the same batch unchanged; the spoke's retry is a duplicate and acks it. | spec §5, §7 "Hub-side pull semantics" |
| Duplicate or resend of a batch | `hs_applied_batch` primary key `(peer, batch_id)`. | The duplicate transaction rolls back and the receiver answers `duplicate`; applying k times equals applying once. | spec §8; `sql/apply_insert_applied.sql` |
| Agent killed mid-batch | The stream is cut; the hub transaction rolls back on incomplete/error input. | The sender still has the open batch and resends it in full; no half transaction is applied. | spec §7, §8; `internal/outbox/cutter.go` |
| Application transaction exceeds `max_txn_rows` or changes a statement-mode primary key | The capture trigger raises before commit; the application transaction rolls back. | Chunk bulk jobs into smaller commits and keep statement-mode keys immutable. | spec §3, §4; T-CAP-8, T-CAP-9 |
| A received batch fails repeatedly (for example a constraint error or bad row) | The batch is retried with backoff; after `max_attempts` (default 10) it becomes `failed` and the peer is blocked for that channel. | Other channels keep flowing; an operator resolves it with `admin batch retry` or `admin batch skip` (or `on_row_error: dead_letter` where enabled), never by hand-editing control tables. | spec §7, §8; `internal/outbox/cutter.go`, `internal/admin/batch.go`, `internal/apply/deadletter.go` |
| Receiver lacks a column in the payload | `409 schema_mismatch`; the whole batch is held and retried, nothing is dropped. | Roll the schema out hub-first with expand/contract; the held batch then applies. | spec §7, §10; runbook `schema-migration.md` |
| Long-running or idle transaction on a node | Other transactions keep syncing; the open transaction delays only itself. | It blocks partition drops while open; the spec suggests `idle_in_transaction_session_timeout` (60 s) on application roles. | spec §5 operational caveats, §10 |
| A peer is offline past `max_outbox_age` (default 7 days) | The janitor excludes it from the purge minimum, so the outbox cannot grow forever; an `active`/`loading` peer is set to `needs_load`, while a `blocked`/`disabled` peer keeps its admin-set status and leaves the floor by age. | When the peer returns it must complete an initial load; a stale unblock or resume is forced to `needs_load` by the delivery-gap check. | spec §5 purge, §9; `internal/janitor/purge.go` |
| Hub database is lost or restored from PITR | Hub state is only in Postgres; hub processes are stateless and can be restarted against the restored primary. | Run `admin rewind --local` on affected spokes and `admin rewind --node` on the hub and/or `admin node reload`; duplicate delivery is harmless. | spec §10; runbooks `hub-failover.md`, `hub-restore.md` |
| Open snapshot load interrupted | Node stays `loading`; hub snapshot is released after `load_ttl` (default 30 min). | The next `/hello` restarts the load from the snapshot step. | spec §9; `internal/hub/load.go`, `internal/agent/load.go` |

## Purge rule

The janitor never deletes outbox rows one by one: it detaches and drops whole
daily partitions of `hs_outbox` and `hs_txn`. A day D is dropped only when D is
at least one full day past (UTC), no transaction started before the end of D is
still open, `pg_stat_activity` has complete visibility of other roles'
transactions, every `hs_txn` row in D has `commit_no` at or below the minimum
`acked_no` of the cursor-holding store peers for its channel (active store
nodes, plus disabled and blocked store nodes still online within
`max_outbox_age`; `needs_load`/`loading` nodes are covered by a load), and the
checks are re-run inside the detach/drop transaction after taking the locks.
Offline nodes past `max_outbox_age` leave the purge floor: active and loading
nodes are moved to `needs_load`, while paused (disabled) and blocked nodes
keep their admin-set status and are excluded from the floor by the same age
cutoff. A later unblock or resume with a stale cursor is caught by the
delivery-gap check, which forces a load (spec §5 "Purge"; `internal/janitor/purge.go`;
runbook `node-lifecycle.md`).

## Where each spec section lives

| Spec section | Topic | Code, docs and assets |
| --- | --- | --- |
| §1 Overview, goals, decisions | Scope, non-goals, design targets, key decisions | `docs/spec.md`; this page; `docs/glossary.md`, `docs/faq.md` |
| §2 Architecture | Roles, components, data flow, deployment | `cmd/hubsync/hub.go`, `cmd/hubsync/agent.go`, `internal/hub/`, `internal/agent/`; `docs/architecture.md` |
| §3 Data model | Normative `hs_*` DDL, invariants | `migrations/00001_control_tables.sql` ... `00017_capture_search_path_hardening.sql`, `sql/` |
| §4 Capture | Triggers, `hs_register`, row/statement modes, admin capture commands | `internal/capture/`, `internal/admin/capture.go`, `migrations/00003_capture_functions.sql` |
| §5 Ordering and batching | Commit ticket, `Next`/`Stream`/`Ack`/`Fail`, resend, purge | `internal/outbox/cutter.go`, `sql/outbox_*.sql`, `internal/janitor/purge.go`, `migrations/00003_capture_functions.sql` |
| §6 Channels and routing | Channels, routes, filters, `sync.yaml`, config version, ownership | `internal/route/`, `internal/syncconf/`, `internal/admin/syncapply.go`, `internal/admin/plancheck.go`, `deploy/sync.yaml` |
| §7 Transport protocol | Auth, endpoints, error envelope, telemetry, wire format | `internal/wire/`, `internal/auth/`, `internal/hub/`, `internal/agent/` |
| §8 Apply and conflicts | Staging, fast/sequential apply, relay, LWW, failed batches, hub capacity | `internal/apply/`, `sql/apply_*.sql`, `internal/hub/admission.go` |
| §9 Initial load and resync | Snapshot load, backfill, reload, rewind, verify | `internal/hub/load.go`, `internal/agent/load.go`, `internal/load/`, `internal/admin/backfill.go`, `reload.go`, `rewind.go`, `rewind_local.go`, `internal/verify/` |
| §10 Operations | Config, PostgreSQL tuning, metrics, alerts, janitor, HA/backup, migrations, security | `internal/config/`, `internal/metrics/`, `internal/janitor/`, `internal/admin/`, `internal/console/`, `deploy/`, `docs/runbooks/`, `docs/security.md` |
| §11 Go layout and conventions | Package layout, libraries, conventions | `cmd/hubsync/`, `internal/`, `sql/`, `migrations/` |
| §12 Testing strategy | Unit, integration, property, smoke, simulator, soak, benchmarks | `test/`, `internal/sim/`, `test/smoke/`, `Makefile`, `docs/benchmarks/` |
| §13 Delivery status | What each milestone delivered, the open soak gate, post-milestone hardening | `CHANGELOG.md` |
| §14 Stocktake workloads | Bulk tables, channels, throughput budget, controls | `deploy/sync.yaml`, `deploy/seed/schema_hub.sql`, `docs/runbooks/stocktake-night.md` |
| §15 Risks and operator decisions | Risks with status; deployment choices and defaults | `docs/spec.md` |
