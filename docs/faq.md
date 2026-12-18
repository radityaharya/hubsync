# FAQ

Short answers to the questions that come up when reading the spec or operating
Hubsync. Each answer points to the normative section or the code.

### What is Hubsync, and what is it not?

A Go service that replicates row-level changes between one central PostgreSQL
hub and many spoke PostgreSQL databases over HTTPS with store-and-forward
delivery. It is a Postgres-only, purpose-built subset of SymmetricDS: most
"multi-master" traffic becomes one-way flows governed by ownership rules rather
than a conflict-resolution engine (spec §1).

Out of scope for v1: databases other than PostgreSQL 14+, automatic DDL
replication, tables without a primary key, partitioned tables, large objects,
`TRUNCATE`, a general-purpose web application or end-user UI (an optional
embedded operations console ships on the hub; see "Is a web console
included?" below), multiple or cascading hubs, CRDTs and sub-second latency
(spec §1 "Non-goals for v1").

### Does it need Postgres extensions or logical decoding?

No. Capture uses plain SQL triggers and the commit ticket is a deferred
constraint trigger with an advisory lock; the driver is `pgx`. That keeps it
portable to managed PostgreSQL (RDS, Cloud SQL, Azure and self-managed) and
avoids replication slots that retain WAL during outages (spec §1 "Key
decisions", §4, §5).

### Why a commit ticket instead of a sequence or transaction-id cursor?

Because what matters is the order transactions commit, and sequences,
transaction-id windows and commit timestamps do not preserve it: an open
transaction can hold a lower sequence, a lower-xid transaction can commit after
a higher-xid one, and timestamps can tie or reorder. The commit ticket takes a
per-node advisory lock at commit time and assigns the next commit number in
true commit order; if a reader sees commit number K, every lower non-aborted
number is visible too (spec §5 "Why simpler cursors fail", "Commit ticket").

Cost: the lock serializes the commit step of transactions that write synced
tables (roughly 500–2,000 capturing commits/s per node depending on storage
flush latency; spec §5). Transactions that capture nothing are unaffected, and
bulk writes should be chunked.

### How is ordering guaranteed?

Only inside a channel. Every synced table belongs to exactly one channel;
batches take whole transactions in commit-number order for that peer and
channel; rows inside a transaction are ordered by `seq`. Different channels are
independent and can arrive out of order relative to each other (spec §5, §6).
By default one transaction may write only one channel
(`hubsync.cross_channel = reject`), so a business transaction stays whole on
the receiver; `split` exists only for unrelated channels (spec §4, §6).

### Why do batches contain whole transactions?

So the receiver never applies half a transaction, for example half a stocktake
posting. `hs_batch` stores the commit-number range, not the rows; a resend
re-runs the same content query and returns the same rows (spec §1, §3, §5).
Apply streams a batch into staging and applies it in one local transaction
(spec §8).

### What happens on retries, duplicates or a crash?

Delivering the same batch twice has the same effect as delivering it once:
`hs_applied_batch(peer, batch_id)` is inserted in the same transaction as the
data; a duplicate batch rolls back and is answered `duplicate`. If a process
crashes between commit and ack, the retry finds the applied batch id and the
cursor advances once (spec §8 "Apply transaction"; T-APPLY-1, T-APPLY-2).
Stop-and-wait returns an unacked batch unchanged until it is acked (spec §5,
§7). See [Failure behaviour](architecture.md#failure-behaviour-plain-language).

### How are conflicts handled?

Ownership first, last-write-wins only where explicitly configured:

- Spoke-owned rows have keys containing `site_id`; the hub never edits them.
- HQ-owned tables are read-only on spokes.
- Shared tables use routes with `lww = true`; the incoming row wins only if
  `(updated_at, updated_by)` is greater than the local row's, using `hs_touch()`
  to stamp writes and soft delete (`deleted_at`) instead of hard `DELETE`.

Every differing LWW decision is written to `hs_conflict_log`; losing writes are
never silent. `hs_touch()` is monotonic on UPDATE, the hub relays its winning
row back to a sender whose incoming row lost, and rows stamped more than
`hub.lww_max_future_skew` ahead are rejected rather than clamped. Inspect
conflicts with `hubsync admin conflicts list|show` and accept a losing incoming
row with `hubsync admin conflicts accept ID`. Clock skew still decides LWW
winners, so run NTP and alert above 2 s (spec §8 "Conflict policy by table
class"; `internal/apply/lww.go`).

### Can a spoke send directly to another spoke?

No. Agents only talk to the hub (they are always the HTTP client). A
`store->store` route makes the hub relay: the applier copies those rows into
the hub outbox with the original `origin`, and the router sends them to every
other target store, never back to the origin (spec §2, §6, §8;
`internal/apply/relay.go`).

### How do schema changes work without DDL replication?

Expand and contract: add nullable or defaulted columns first, roll out to the
hub and then to spokes, and drop old columns only after every node runs the new
code and no live outbox partition mentions them. Until a spoke has a new
column, a hub batch containing it is held with `schema_mismatch` and retried;
nothing is dropped. After a migration on a statement-mode table, regenerate the
generated triggers with `hubsync admin capture install --table T` and run
`capture verify` (spec §10 "Schema migrations"; runbook
[`schema-migration.md`](runbooks/schema-migration.md)).

### How does a new spoke get existing data?

The hub sets it `needs_load`; on its first `/hello` the hub answers
`reload_required` and runs a snapshot load from one `REPEATABLE READ` snapshot,
streaming each hub-to-store table and setting the spoke's cursors to `K` when
finished. Existing spoke-owned rows reach the hub through `admin backfill`
(5,000 rows per transaction) or normal capture (spec §9; runbook
[`add-a-spoke.md`](runbooks/add-a-spoke.md)).

### What if a spoke is offline for days?

The design tolerates a 7-day outage without manual repair: the spoke keeps its
own unacked outbox, and when it returns it catches up. On the hub, the janitor
keeps the spoke's partitions while it is within `max_outbox_age` (default 168h,
minimum 24h); a peer offline longer than that leaves the purge minimum so the
outbox cannot grow without bound. An `active` or `loading` node is marked
`needs_load` and must complete an initial load when it returns; a `disabled`
or `blocked` node keeps its status and leaves the floor by age, and a later
unblock or resume with a cursor behind purged history is forced to `needs_load`
by the delivery-gap check (spec §1, §5 "Purge", §9).

### How is a stocktake burst kept away from sales?

Bulk tables use statement capture mode; stocktake tables sit in the `stocktake`
channel at priority 90 with no reserved hub workers, while `trading` keeps
reserved workers and priority 20. When the hub has no free apply slot for a
channel it answers `429 channel_busy` for that channel only; data waits in the
spoke outbox in order. `channel_backlog_limit` bounds a store's own unacked
hub-outbox rows on a channel (its `/pull` backlog) and answers `429` only to
that store's pushes on that channel when over the limit; other stores are
unaffected, and pulls stay open to drain it (spec §6, §7, §14; runbook
[`stocktake-night.md`](runbooks/stocktake-night.md)).

### Where do channels, tables and routes live?

In the hub database (`hs_channel`, `hs_table`, `hs_route`), written
declaratively from the `sync.yaml` file in git with `hubsync admin plan -f`
and `hubsync admin apply -f`. They are not in the per-process YAML config,
which holds only node/role connection, TLS, logging and tuning settings. The
hub distributes configuration to agents via `/v1/config` and a bumped
`config_version` (spec §6, §10; [`deploy/sync.yaml`](../deploy/sync.yaml)).

### What are the important size limits?

- A captured row may not exceed 1 MiB (`hs_capture_row` raises an exception;
  spec §4).
- One transaction may capture at most `hubsync.max_txn_rows` (default 500,000;
  spec §3, §4).
- A channel batch has soft limits `max_rows` and `max_bytes`, but always takes
  at least one transaction; a body over 1 GiB uncompressed is rejected as
  `too_large` (spec §3, §5, §7).
- Retry limit `max_attempts` is 10 by default (spec §5, §8, §10).

### Is a web console included?

Yes: the hub serves the console on its admin listener under `/console/` (by
default `127.0.0.1:9090`; `hub.console.listen` can give it its own address).
It creates an `admin` user with a random password on first start, logs it once,
forces a change at first login, and can be recovered with
`hubsync admin console reset-password`. The UI is embedded from `web/` by
`make web`; without `web/` the binary serves a built-in "not built" page while
the JSON API still works ([`docs/quickstart.md`](quickstart.md#web-console),
[`docs/security.md`](security.md), runbook [`console.md`](runbooks/console.md)).

### How do I check that two nodes agree?

Use `hubsync admin verify --table T --node N --hub-dsn HUB_DSN --node-dsn
NODE_DSN` (or `HUBSYNC_VERIFY_HUB_DSN` / `HUBSYNC_VERIFY_NODE_DSN`). It
compares row counts and per-key-range checksums; exit codes are 0 equal, 3
differences found, 1 error (spec §9; `internal/verify/`).

### Where do I find known limitations?

Milestone history and limitations are in [`CHANGELOG.md`](../CHANGELOG.md);
measured limits are in [`runbooks/limits.md`](runbooks/limits.md).

