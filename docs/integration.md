# Integrating an application schema with Hubsync

This is the guide an application team reads before putting a schema on
Hubsync. Every rule below cites the normative section of
[`docs/spec.md`](spec.md).
The declarative config reference is [`docs/sync.schema.json`](sync.schema.json)
and the operator procedures are in [`docs/runbooks/`](runbooks/).

## 1. What a table needs

A synced table is an ordinary PostgreSQL table, registered in `sync.yaml`
under `tables` with one channel and declared in `hs_table` by
`hubsync admin apply` (spec §3, §6). It must satisfy all of these rules:

- **Primary key.** Every synced table has a primary key and is registered in
  `hs_table` with one channel. Multi-writer keys are never serial: use
  `(site_id, local_id)`, UUIDv7, or another globally unique value (spec §3
  "Rules for application tables"). `admin plan` reports `pk_missing` as an
  error and `hubsync admin capture install` checks that the catalog primary
  key matches `hs_table.pk_cols` (spec §4).
- **Primary-key values.** The spec does not declare a list of allowed
  primary-key column types; it requires a primary key whose values are unique
  across writers. Capture builds the key as `jsonb_build_object(...)` and the
  wire carries `pk` as JSON (spec §3 `hs_outbox`, §4, §7), so key columns must
  have a stable JSON rendering on every node. Prefer integer, UUID, text or
  numeric keys. `admin plan` and `admin capture install` print a
  `pk_type_not_canonical` warning (never an error) naming the column and its
  declared type when a key column is `timestamp`, `timestamptz`, `float4`,
  `float8`, `json` or `money`, or a domain over one of them (D-035). Measured:
  the same `timestamptz` instant is captured as `...T10:00:00+00:00` in a UTC
  session and `...T19:00:00+09:00` in an `Asia/Tokyo` session, so two nodes (or
  two sessions) can spell one key two ways (D-028 item 4); `float8`
  `0.1234567890123456789` renders as `0.123456789012346` with
  `extra_float_digits = 0` and `0.12345678901234568` with `3`; `money` output
  follows `lc_monetary` per the PostgreSQL documentation (not reproduced here:
  the test image has only the C and en_US locales). `json` cannot
  be a PostgreSQL primary key (no btree operator class), so that case can only
  appear through a domain over a different type; it is listed for completeness.
  `admin plan` also warns `pk_wide` when a primary key has more than 8 columns
  (implementation check, not a spec limit).
- **Partitioned tables.** Partitioned tables and individual partitions are out
  of scope for v1 (spec §1 "Non-goals for v1"; spec §4: transition tables are
  not allowed on individual partitions or with column lists). `admin plan`
  reports `table_partitioned` as an error and `capture install` refuses a
  relkind of `p` or a partition.
- **UNLOGGED tables and inheritance (warnings, D-035).** The spec does not
  reject them and neither do `admin plan` or `capture install`; both print one
  warning line per table to stderr and carry on (exit code 0, or 1 with
  `--strict`). `table_unlogged`: crash recovery empties an UNLOGGED table on
  that node while the `hs_outbox` rows the trigger wrote survive (verified by hand on
  PostgreSQL 18 with an AFTER INSERT trigger copying each row to a logged table:
  after `kill -9` of the checkpointer, which forces crash recovery, the UNLOGGED
  table went from 3 rows to 0 while the 3 copied rows and a logged table stayed). Fix:
  `ALTER TABLE t SET LOGGED`. `table_inheritance_parent`: a row trigger on the
  parent does not fire for rows stored in a child, also when the statement
  names the parent (verified: an `UPDATE parent` that touched one parent row and
  one child row captured only the parent's). `table_inheritance_child`: the
  parent's trigger does not cover the child, and the primary key is per table,
  so the same key can exist in the parent and the child. Fix: register and
  capture each table of the family on its own, or stop using inheritance.
  Partitioned parents and partitions are unchanged: `admin plan` and
  `capture install` reject them and print no eligibility warning for them.
- **Foreign keys.** Foreign keys between synced tables stay inside one
  channel and are `DEFERRABLE INITIALLY IMMEDIATE` so the applier can defer
  them per batch. `admin plan` rejects a foreign key that crosses channels
  (`fk_cross_channel`) and one that is not deferrable
  (`fk_not_deferrable`) (spec §3, §6).
- **Statement-mode keys are immutable.** Tables in statement capture mode have
  immutable primary keys; the capture trigger raises if a statement changes
  one. `admin plan` warns on every statement-mode table
  (`statement_mode_pk_mutable`) and rejects an outgoing foreign key whose
  referential action rewrites its referencing columns (`ON UPDATE CASCADE`,
  `ON UPDATE SET NULL`, `ON UPDATE SET DEFAULT`, `ON DELETE SET NULL`,
  `ON DELETE SET DEFAULT`, respecting a `SET NULL`/`SET DEFAULT` column list on
  delete) when those columns include the table's primary key
  (`statement_mode_pk_cascade`): PostgreSQL runs an `UPDATE` on the referencing
  child, which changes the key or violates `NOT NULL`. `ON DELETE CASCADE`
  deletes child rows and is captured as deletes; `SET NULL`/`SET DEFAULT` on
  non-key columns are captured as normal updates (spec §3, §4; §6).
- **LWW columns.** Tables on a last-write-wins route (`lww: true`) carry
  `updated_at timestamptz NOT NULL` and `updated_by text NOT NULL`, maintained
  by `hs_touch()`, and use soft delete (`deleted_at`) instead of `DELETE`
  (spec §3, §8).
- **Filters.** Columns used in a route `filter_expr` are immutable after
  insert (spec §3, §6). `admin plan` rejects `;`, `--`, `/*` and expressions
  that fail `EXPLAIN` against the generated query, but it is not a sandbox
  (spec §6; runbook [`sync-config.md`](runbooks/sync-config.md)). A filter
  without `:target` is validated by the per-table `EXPLAIN` with no bound
  argument, so it still reaches the seq-scan warning check.
- **Additive schema changes.** New columns must be nullable or have a
  `DEFAULT` (spec §3, §10 "Schema migrations").
- **Limits.** A captured row may not exceed 1 MiB; one transaction may capture
  at most `hubsync.max_txn_rows` rows (default 500,000) (spec §4; see
  sections 8 and 9 below). `TRUNCATE` on a synced table is blocked outside
  the initial loader (spec §4).
- **Table-name spelling.** There is one canonical spelling everywhere Hubsync
  stores or compares a table name (`hs_table`, `hs_outbox`, wire rows,
  `hs_stage`, `sync.yaml`, routes and the generated routing SQL): the schema
  and relation names exactly as in the catalog, joined by one dot, with no
  quoting — for example `app.order`, `public.Mixed Case`, `select.user`.
  Quoting (`pgx.Identifier.Sanitize`, `format('%I')`) is applied only where SQL
  text is built. A schema or relation name that contains a dot or a double
  quote cannot be split back unambiguously, so `hubsync admin plan`,
  `hubsync admin apply`, `hubsync admin capture install` and the capture
  generator reject such a table with an error naming it (spec §3 "Table
  names", D-028 item 5).

## 2. Ownership: who may write which rows

Ownership first, conflicts only where explicitly configured. The three table
classes are (spec §8 "Conflict policy by table class"):

| Class | Who writes | Mechanism |
| --- | --- | --- |
| Spoke-owned (for example `sale`, `stocktake_line`) | One spoke per row; the key contains `site_id` | None needed; the hub never edits these rows |
| HQ-owned (for example `product`, `price`) | Hub only | None needed; spokes hold read-only privileges |
| Shared (`lww: true`, for example `customer`) | Anyone | Last-write-wins on `(updated_at, updated_by)` |

Ownership is enforced by database privileges, not by convention. On spokes the
application role has no write privilege on hub-owned tables; on the hub it has
none on spoke-owned tables. Only the `hubsync` role writes them (spec §6
"Ownership enforcement"). Check that routes and privileges agree with:

```sh
hubsync admin ownership check --config /etc/hubsync/config.yaml
```

It exits `3` when it finds a write-privilege or owner mismatch (and prints
`no_route` as informational only); pass `--group hub` or `--group store` and
repeat `--role` to check specific application roles. `admin plan` includes the
hub-side ownership checks as warnings; the separate command is still needed on
spokes and for explicit role lists (runbook [`sync-config.md`](runbooks/sync-config.md)).

A spoke must only write rows it owns unless the route is `lww: true` because
Hubsync has **no conflict resolution** for spoke-owned and HQ-owned tables
(spec §8): if two nodes write the same key outside an LWW route, there is no
merge rule and the last applied row image silently replaces the other. Database
privileges make that mistake impossible for application roles, and the
ownership check finds disagreements between routes and privileges, but a
superuser or the `hubsync` role can bypass privileges. If two groups genuinely
must write the same rows, put the table on a shared route with `lww: true`
(spec §6, §8) or give the rows disjoint keys.

The hub also enforces ownership on every `/v1/push` (spec §6, §8). Each pushed
row's `origin` must equal the authenticated pushing node id; a row claiming
another or an unknown origin rejects the whole batch as `bad_batch` (no partial
apply). Tables can declare `owner_key: <column>` in `sync.yaml`: that NOT NULL
primary-key column's value in each pushed row must equal the pushing node's
`hs_node.owner_id` (default `node_id`), otherwise the whole batch is rejected
as `bad_batch` with `reason="owner_violation"`. Rejections are counted in
`hubsync_rows_rejected_total{channel,reason}` (`origin_mismatch` or
`owner_violation`), recorded in `hs_meta` `push_error:<node_id>`, and shown by
the console and `hubsync status`. Relayed hub-to-spoke rows on the pull path
legitimately carry other origins and are not affected. `admin plan` validates
`owner_key` (column exists, NOT NULL, part of the primary key) and reports hub
ownership privilege/owner mismatches as plan warnings; `hubsync admin ownership
check` remains available for spokes and explicit role lists. Rows whose table
has no `store->hub` route are still skipped and acknowledged, but the hub also
writes `push_skipped:<node_id>` for the console and logs an ERROR-level hourly
summary in addition to the rate-limited WARN.

By default one transaction may write only one channel
(`hubsync.cross_channel = reject`, set by `hubsync admin init`), so the receiver
applies each business transaction whole. With `split`, each channel's part is
delivered separately and cross-channel atomicity is lost; use it only for
channels with no business link (spec §4, §6, `admin init --cross-channel`).

## 3. Conflicts: how they are decided and logged

For a table whose route has `lww: true`, the rule is exact and identical on
every node (spec §8 "Conflict policy by table class"):

- The incoming row replaces the local row only if
  `(incoming.updated_at, incoming.updated_by) > (local.updated_at, local.updated_by)`,
  comparing `updated_by` as text to break ties.
- On the fast path, collapse keeps per primary key the staged row with the
  greatest `(updated_at, updated_by)` (the earliest of equal versions), not the
  last row, because the LWW rule overrides the ordinary collapse rule (spec §8,
  D-028 item 2).
- `hs_touch()` is a `BEFORE INSERT OR UPDATE` row trigger that sets
  `updated_by = current_setting('hubsync.node_id')`, and does nothing while
  `hubsync.applying = on`. On INSERT it uses `clock_timestamp()`; on UPDATE it
  is monotonic: `greatest(clock_timestamp(), OLD.updated_at + interval '1
  microsecond')`, so a lagging node clock never moves a row's version
  backwards. Application writes must let `hs_touch()` stamp the row;
  `hubsync admin capture install` also installs the touch triggers for an LWW
  table and removes them when the table no longer has an enabled LWW route;
  `capture verify` reports stale touch triggers on a non-LWW table as orphan
  triggers (spec §4, §8).
- Shared tables use soft delete (`deleted_at`). A hard `DELETE` on an LWW table
  fails the batch as `apply_failed` (spec §8).
- Every differing decision is written to `hs_conflict_log` with the local row,
  the incoming row and the decision `incoming_won` or `local_won`; losing
  writes are never silent (spec §3, §8). The counter
  `hubsync_conflicts_total{table,decision}` counts those rows (spec §10).
- A losing incoming row at the hub (`local_won`) causes the hub to relay its
  winning row with origin `hub` so the sender converges; ordinary relayed rows
  keep their origin and never echo back to it (spec §6, §8).
- The hub rejects LWW rows whose `updated_at` is further in the future than
  `hub.lww_max_future_skew` (default 5m; 0 disables) through `on_row_error`
  (block or dead_letter), counted in `hubsync_lww_future_rejected_total{table}`;
  timestamps are never clamped. `hubsync admin backfill` refuses future-stamped
  rows unless `--allow-future-timestamps` is given (spec §8, §9).
- Operate on conflicts with `hubsync admin conflicts list`, `show ID` (add
  `--rows` only when business data is acceptable) and `accept ID --by USER`
  (re-emits the losing incoming row with a fresh version so it wins everywhere
  and records the operator; it locks the local row read and retries a
  version-guarded upsert against a concurrent insert, so its fresh version is
  always newer than a concurrent local write). The fresh stamp is rounded up
  to one unit of the `updated_at` column's stored timestamp precision (1 µs
  default, 1 ms for `timestamptz(3)`, 1 s for `timestamptz(0)`) so it stays
  strictly greater after storage and the emitted outbox row carries the same
  stored value as the local row, and the retry loop is capped at three
  attempts with a clear error when the conflicting row remains unreadable
  (mismatched primary key or row-level security). The apply transaction and
  the admin conflict, backfill, purge-tombstone, capture install/remove and
  plan filter-EXPLAIN transactions pin `standard_conforming_strings = on`,
  and so do the outbox cutter transactions used by hub incremental pull
  (cut, batch count/content read, ack) and the console spoke-detail batch
  lookup, so generated column-name and routing-predicate string literals
  keep backslashes literal under a session, role or database default of off. `admin capture install`/`remove` also pin it for the DDL they execute:
  row-mode trigger arguments are parsed at `CREATE TRIGGER` time, while
  each generated statement-mode capture function carries
  `SET standard_conforming_strings = on` itself because its dollar-quoted
  body is parsed on first execution in the writing session.
  Old soft-deleted rows are
  hard-deleted only by
  `hubsync admin lww purge-tombstones --older-than DUR --confirm` when every
  active peer's cursor, and every disabled/blocked peer still within
  `hub.max_outbox_age` or whose cursor is at or above the channel
  `purge_watermark:<channel>` (missing or non-numeric counts as 0), has passed
  the deletion commit; a stale peer below the watermark is excluded because
  the delivery-gap check forces a load before incremental rows resume. Without
  `--confirm` it is a dry run, and unprovable rows are refused (spec §8).
  The deletion-commit proof decodes the candidate and outbox primary keys to
  the table's column values rather than comparing `jsonb` text, so a
  `timestamptz` key captured in another session `TimeZone` or offset still
  matches; the purge transaction also pins `standard_conforming_strings = on`
  so quoted key column names stay literal under any session default.
- Hard-deleting a tombstone discards the version fence for that key. The
  cursor check covers hub delivery, not a store's local `store->hub` outbox: a
  stale or offline store, or one about to reload (the reload drains pending
  local outbox batches for the tables it will replace before taking the
  snapshot, spec §9), can still push an older unacked write for the key after
  the purge. The hub has no row left to reject it, so it inserts and relays the
  row, resurrecting it; the same applies whenever a store has old unsent outbox
  writes for a purged key. Before `--confirm`, ensure spokes are caught up and
  drained, or their old outbox rows resolved, especially for shared
  store-writable LWW tables.
- In the sync config, `lww: true` requires `capture: row` for every table in
  the route and flows exactly `store->hub`, `hub->store` and `store->store`
  (spec §6, §8; enforced by `internal/syncconf` and `admin plan`).
- Other unique constraints (for example a unique email) can still conflict
  across nodes; they surface as `apply_failed` and v1 does not resolve them
  (spec §8).
- If any table in a batch needs the sequential apply path (for example a
  secondary unique constraint), the whole batch is applied sequentially in
  commit order; mixing fast and sequential tables is not allowed (spec §8,
  D-028 item 1).

## 4. Poison rows: block versus dead_letter

A failed batch always rolls back the whole batch transaction; a transaction is
never partly applied (spec §8 "Failed batches"). The failure behaviour is:

- The agent retries with backoff up to `max_attempts` (default 10). After that
  the batch becomes `failed` and the peer is `blocked` for that channel only;
  other channels keep flowing (spec §7, §8, §10). For a batch pulled by a spoke
  the batch state lives on the hub: the spoke reports `POST /v1/ack` with
  result `failed`, the hub counts the attempt, and after `max_attempts` the hub
  stops serving that channel to that node (`204`) until an operator resolves
  it (spec §7, §8).
- `on_row_error: block` (the default) keeps the channel blocked until an
  operator acts. `on_row_error: dead_letter` bisects the failing batch by
  transaction, writes failing transactions **whole** to `hs_dead_letter`, and
  applies the other transactions of the batch; a transaction is never partly
  applied (spec §3 `hs_dead_letter`, §8).
- `hub.on_row_error` (config, `block` or `dead_letter`) is written to
  `hs_meta` key `on_row_error` at hub start (spec §10, D-029). Spokes use
  `agent.on_row_error` (optional, default `block`) for hub-to-spoke batches;
  it is never read from `hs_meta` (spec §10; runbook
  [`blocked-channel.md`](runbooks/blocked-channel.md)). Per the runbook,
  `schema_mismatch`, `bad_batch` and transient database errors still block in
  `dead_letter` mode, and a batch with more than 64 failing transactions still
  blocks; dead-lettered data is not applied and must be repaired or re-entered
  by hand. Only SQLSTATE class 23 failures from the forced deferred-constraint
  check are dead-letterable; any other error there aborts bisection and rolls
  the whole batch back to retry.
- Resolve a failed or poison batch with
  `hubsync admin batch list --status failed`,
  `hubsync admin batch retry BATCH_ID` after fixing the cause, or
  `hubsync admin batch skip BATCH_ID --confirm` when the data loss is accepted
  (`skip` marks the batch acked, advances the cursor, records who did it, and
  logs at `WARN`; without `--confirm` it only previews and exits 2). Inspect
  dead letters with `hubsync admin deadletter list` and
  `hubsync admin deadletter show DEAD_LETTER_ID` (add `--rows` only when you
  need the row JSON; never paste it into tickets or logs), then either
  `hubsync admin deadletter replay ID` (re-applies the stored transaction
  through the normal path; use after fixing the cause) or
  `hubsync admin deadletter discard ID` (records the operator and leaves the
  data unapplied) (spec §8; runbook
  [`blocked-channel.md`](runbooks/blocked-channel.md)).
- Avoid poison rows by design: keep check/unique/foreign-key constraints
  satisfiable on every node for every synced row, and note that a disagreeing
  constraint on one node blocks that channel (not the others).

## 5. Schema migrations: additive first, hub then spokes

Schema changes are not replicated; they ship through your deploy pipeline
(spec §1, §10 "Schema migrations (expand and contract)"). The six spec steps,
in order:

1. Write migrations so each step is backward compatible: add columns as
   nullable or with a `DEFAULT`; never rename or drop a column in the same
   release that stops using it (spec §10 step 1; spec §3).
2. Roll out to the **hub first**, then to spokes. Until a spoke has the new
   column, a hub batch containing it is held by that spoke with
   `schema_mismatch` (HTTP 409) and retried; nothing is lost or dropped (spec
   §7, §10 step 2).
3. Spoke batches without the new column apply to the newer hub schema and the
   column takes its default (spec §10 step 3).
4. Drop old columns only after **every** node runs the new code and no live
   outbox partition mentions the column (spec §10 step 4).
5. After a migration on a statement-mode table, re-run
   `hubsync admin capture install` on every node so generated functions are
   current. `capture verify` checks triggers, mode, key columns and relation
   kind but does **not** compare function bodies (spec §10 step 5).
6. `hs_meta.schema_version` is set to the goose schema version after
   migrations run and reported in `/v1/hello` (spec §10 step 6). On this branch use
   `hubsync admin migrate status` as the authority for a database's embedded
   migration version; see [`upgrade.md`](runbooks/upgrade.md).

Useful commands during a schema change:

```sh
hubsync admin migrate status --config /etc/hubsync/config.yaml
hubsync admin capture install --all --config /etc/hubsync/config.yaml
hubsync admin capture verify --config /etc/hubsync/config.yaml
```

Follow the full procedure, including held-batch and contract checks, in
[`schema-migration.md`](runbooks/schema-migration.md).

## 6. Generated and identity columns (D-028)

- Generated columns (`GENERATED ALWAYS AS (expr) STORED`) appear in
  `hs_outbox.row_data` because the capture trigger serializes the full row, but
  the applier excludes generated and dropped columns from its column list and
  the receiver recomputes them locally (spec §4, §8).
- `GENERATED ALWAYS AS IDENTITY` columns are **not** excluded: the origin's
  value is data. An `INSERT` that lists one uses `OVERRIDING SYSTEM VALUE` on
  both the fast and sequential paths, and an existing row keeps its local
  identity value on conflict (the column is left out of `DO UPDATE SET`)
  (spec §8, D-028 item 3, D-032).
- Consequences for application teams: because identity values are copied, a
  local sequence is not a safe multi-writer key (spec §3); use globally unique
  keys. Existing identity sequences on receivers are not advanced by applied
  values; account for that when a receiver also allocates identity values
  locally (only HQ-owned rows are written on the hub, spoke-owned rows on the
  spoke; shared tables should not use a local serial key).
- Other D-028 apply rules that application schemas can observe: if any table in
  a batch needs the sequential path the whole batch is applied sequentially
  (item 1); LWW keeps the greatest version rather than the last row (item 2);
  timestamp primary keys admit the spelling limitation in item 4; and table
  names use the canonical unquoted spelling (item 5, section 1 above).

## 7. Idempotent writes

Delivering the same batch twice has the same effect as delivering it once:
`hs_applied_batch(peer, batch_id)` is inserted in the same transaction as the
data; a duplicate batch rolls back and the receiver answers `duplicate`
(spec §8 "Apply transaction"; T-APPLY-1, T-APPLY-2). Resending a batch re-runs
the same content query over the stored `(from_no, to_no]` range and returns the
same rows, because committed transactions never change (spec §5). A crash
between commit and ack is safe: the retry finds the batch id and replies
`duplicate` (spec §8; [`architecture.md`](architecture.md) "Failure
behaviour").

The applier's operations are primary-key upserts and deletes (collapse keeps
the last change per primary key; LWW compares versions), and capture triggers
do not fire while the applier runs because it sets `hubsync.applying = on`
(spec §4, §8). Application tables must therefore be safe to upsert by primary
key and delete by key in any retry or replay, and foreign keys/checks must be
satisfied by the final state of a batch (`SET CONSTRAINTS ALL DEFERRED` in the
apply transaction, spec §8). Replays from `admin rewind`, `admin backfill` and
restores are expected to produce harmless duplicates (spec §9, §10 "High
availability and backup").

## 8. Large transactions and row limits

- One transaction may capture at most `hubsync.max_txn_rows` rows (default
  500,000). It is a database-level setting written once by `hubsync admin init`
  (`--max-txn-rows`), and `hs_register()` raises
  `hubsync: transaction captures more than ... rows; commit in smaller chunks`
  when the total is exceeded (spec §3, §4, §10). Bulk jobs must commit in
  chunks; a stocktake posting of 30,000 rows fits easily (spec §3, §14).
- A single captured row larger than 1 MiB raises
  `hubsync: row in <table> exceeds 1 MiB` (spec §4). Check large text/JSON
  columns before syncing a table.
- A batch has soft limits `max_rows` and `max_bytes` per channel but always
  takes at least one transaction, however large; a body over 1 GiB
  uncompressed is rejected as `too_large` (spec §3 `hs_channel`, §5, §7;
  [`faq.md`](faq.md)).
- A capturing transaction takes the commit ticket at commit, so very high
  commit rates queue on the per-node advisory lock (roughly 500 to 2,000
  capturing commits per second per node, spec §5). Keep transactions short and
  batch writes rather than committing one row at a time.
- Operational caveats inside capturing transactions: do not run
  `SET CONSTRAINTS ALL IMMEDIATE` (it fires the commit ticket early and holds
  the lock for the rest of the transaction); prepared (two-phase) transactions
  are not supported on synced databases (spec §5 "Operational caveats").
- One transaction writing two channels is rejected by default
  (`hubsync.cross_channel = reject`) (spec §4, §6).

## 9. Bulk loads and capture modes

- **Row mode** is the default: one generic per-row trigger. **Statement mode**
  uses generated per-statement triggers with transition tables. Pick statement
  mode for tables whose statements regularly touch more than about 50 rows
  (stocktake lines, adjustments, price loads); both modes produce the same
  outbox content for the same changes (spec §4 "Behaviour that must hold").
- Statement mode needs three triggers per table and an immutable primary key;
  partitioned application tables are out of scope, as transition tables are
  not allowed on individual partitions or with column lists (spec §1, §4).
- After any migration on a statement-mode table, re-run
  `hubsync admin capture install --table T` (or `--all`) on every node and
  `hubsync admin capture verify`; verify does not compare function bodies
  (spec §10 step 5; [`schema-migration.md`](runbooks/schema-migration.md)).
- Set the mode per table in `sync.yaml` (`capture: row` or
  `capture: statement`; see [`sync.schema.json`](sync.schema.json)). Changing a
  table's capture mode is a `--confirm` change in `admin plan`/`apply`
  (spec §6).
- **Bulk ingest and existing data.** Write bulk work in multi-row `INSERT` or
  `COPY` statements chunked into transactions (for example 500 to 2,000 count
  lines per transaction; spec §14). Existing spoke-owned rows reach the hub
  with `hubsync admin backfill --table T` (5,000 rows per transaction by
  default, at the table's channel priority; spec §9). A new store receives
  hub-to-store tables through the snapshot load on its first `/hello` (spec
  §9). Adding or enabling a store-targeting route does not send existing rows;
  `admin plan` prints the `hubsync admin backfill --table T --node N` command
  and `admin apply` requires `--confirm` (spec §6).
- `TRUNCATE` on a synced table is blocked by a trigger except while the loader
  runs (`hubsync.applying = on`) (spec §4). Never use
  `session_replication_role = replica` on synced tables outside the loader; it
  silences capture (spec §4).

## 10. Clocks (2 s for LWW)

All timestamps are UTC, and clocks are NTP-synchronised; this matters only for
last-write-wins tables (spec §2 "Deployment"). Clock skew decides LWW winners:
run NTP on every node and alert when a node's clock differs from the hub's by
more than 2 seconds; skew is reported in `/v1/hello` and exposed as
`hubsync_clock_skew_seconds{peer}` (spec §7, §8, §10 "Alerts").
`hs_touch()` uses PostgreSQL `clock_timestamp()` on the writing node to stamp
`updated_at` and the node id for `updated_by`; both values travel with the row,
so comparing them across nodes depends on the clocks being close (spec §8).
`hubsync doctor` reports clock skew against the hub's `Date` header for agents
(runbook [`doctor.md`](runbooks/doctor.md)).

## 11. What to monitor

Scrape `/metrics` on the admin listener (never public; default
`127.0.0.1:9090` for the hub and `127.0.0.1:9091` for an agent, spec §10
"Configuration", "Metrics"). The four numbers an application team and its
operators watch are:

| Metric | What to watch |
| --- | --- |
| `hubsync_peer_lag_seconds{peer,channel}` | Age of the oldest hub-to-store transaction not acked by the peer; alert thresholds in spec §10: `trading` above 900 s for 10 minutes, `catalog` above 1 hour, `stocktake` above 6 hours. Default `deploy/sync.yaml` has no hub-to-store `trading`/`stocktake` flow, so those alerts use `hubsync_peer_reported_lag_seconds` for store-to-hub lag. |
| `hubsync_peer_reported_lag_seconds{peer,channel}` | Age of the oldest store-to-hub transaction not acked, as last reported by the active peer in `/v1/hello` telemetry (`lag.oldest_age_s`). Trading and stocktake alerts use this for their store-to-hub flow; absent until an active spoke reports telemetry. |
| `hubsync_peer_backlog_rows{peer,channel}` | Rows waiting for the peer; it should drain after a burst. A growing backlog with low lag means a large flow; a growing backlog with lag means the peer is not applying. |
| `hubsync_batches_total{channel,direction,result}` | Batches sent, applied, duplicate and failed. Any sustained `failed` means a blocked channel (spec §10 "Alerts"); never sum across `direction` (`sent`, `received`, `applied`) (D-030; blocked counts as failed). |
| `hubsync_conflicts_total{table,decision}` | Rows written to `hs_conflict_log` (`incoming_won` / `local_won`), for LWW tables you share; inspect `hs_conflict_log` when this moves unexpectedly. |
| `hubsync_lww_future_rejected_total{table}` | LWW rows rejected because `updated_at` was beyond `hub.lww_max_future_skew`; check NTP and look for a misconfigured writer. |

Operators must also keep `hubsync_default_partition_rows` at `0` (alert above
0, or fewer than 2 future partitions), and watch
`hubsync_commit_ticket_waiters` (above 20 for 5 minutes), a failed batch in
`hs_batch`, and `hubsync_clock_skew_seconds{peer}` above 2 s on nodes with LWW
tables (spec §10 "Metrics", "Alerts"; [`alerts.md`](runbooks/alerts.md)). The
full metric table is in spec §10.

The **web console** is served by the hub on its admin listener under
`/console/` (default `http://127.0.0.1:9090/console/`; `hub.console.listen` can
give it its own address). On first start it creates `admin` with a random
password logged once in the hub log
(`console: initial credentials generated` and the plain
`hubsync console: initial login ...` line) and forces a change at first login;
`hubsync admin console reset-password` recovers a forgotten password. The
console shows spokes and their status, failed batches and errors, conflicts,
and the configuration plan/apply actions; see [`console.md`](runbooks/console.md)
and [`quickstart.md`](quickstart.md#web-console).

## 12. How to test locally

Run the complete local fleet with one command (it builds the binary, starts a
throwaway PostgreSQL container with a hub and one database per spoke, runs
`admin init`, applies `deploy/sync.yaml`, starts the hub with the console and
one agent per spoke, generates traffic and seeds console states):

```sh
make demo
```

Defaults are `SPOKES=6 PG_PORT=56171 HUB_PORT=18443 ADMIN_PORT=19090`; pass
other values to `make demo` if those ports are busy. The script prints the
console URL, the first-run username and password, PIDs, log directory
`/tmp/hubsync/demo/logs` and how to stop. `store-1`/`store-2` show an LWW
conflict in `hs_conflict_log`, `store-3` has a secondary `CHECK` constraint
that makes one hub product a poison row in a failed catalog batch, `store-4`
is disconnected and `store-5` is paused. Verify the fleet with:

```sh
scripts/demo-fleet.sh --check
```

and stop it and remove the container with `make demo-down`. Details are in
[`demo-fleet.md`](runbooks/demo-fleet.md). For the Compose stack with two hub
processes, HAProxy and toxiproxy, see [`quickstart.md`](quickstart.md).

## 13. Before go-live

Work through the one-page checklist in
[`integration-checklist.md`](runbooks/integration-checklist.md), which lists
each command to run on the hub and on every spoke with its expected output.
For a first spoke, also follow [`add-a-spoke.md`](runbooks/add-a-spoke.md);
for configuration edits, [`sync-config.md`](runbooks/sync-config.md); for
upgrading the binaries, [`upgrade.md`](runbooks/upgrade.md).
