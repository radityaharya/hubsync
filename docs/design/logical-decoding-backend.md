# Design: optional logical-decoding capture backend

Status: proposed, gated and optional. **Update after the hs-integration
merge:** capture and TRUNCATE-guard triggers are `ENABLE ALWAYS` (migration
00009), so `session_replication_role = replica` no longer bypasses capture;
the coverage comparison below describes the earlier code. Line citations
predate the merge. A second capture backend beside the
trigger + commit-ticket backend (`docs/spec.md` §4, §5), chosen per node (or
per database) only where PostgreSQL supports and the operator accepts its
operational costs.

## Problem

Today capture is implemented entirely inside application transactions with
triggers (`migrations/00003_capture_functions.sql:5-60`,
`internal/capture/gen.go:150-400`) and a deferred commit-ticket trigger that
takes a per-node advisory lock at commit and assigns `commit_no`
(`migrations/00003_capture_functions.sql:74-93`). That gives portability and
no replication slots, but has real costs:

- **Throughput ceiling:** every capturing commit serializes on
  `pg_advisory_xact_lock(hashtext('hubsync.commit_ticket'))`, which is held
  until the transaction ends and includes the WAL flush/commit step. The
  benchmark peaks at **1,340.6 commits/s with 8 workers** and falls to
  **938.2 commits/s at 32 workers** (388.7 at 1 worker) on a loaded host
  (`docs/benchmarks/RESULTS.md:11`); the spec estimates 500-2,000 commits/s
  (`docs/spec.md:472`). The 8->32 worker regression is lock contention.
- **Capture bypass and write-path overhead:** triggers run per row/statement
  on every write (row-mode capture was 2.443x bare insert on that host,
  `docs/benchmarks/RESULTS.md:9`) and are bypassed by
  `session_replication_role = replica`, disabled triggers, or manual trigger
  drops (`docs/spec.md:417`). `TRUNCATE` is blocked rather than captured
  (`migrations/00003_capture_functions.sql:63-70`).
- **Ordering is reconstructed in user space:** the commit ticket is clever but
  couples every capturing commit to one advisory lock.

PostgreSQL logical decoding exposes the WAL commit order directly and captures
committed changes without triggers. It is attractive as an optional backend
for high-commit-rate sites or managed services that support it, but it carries
slot, failover and WAL-retention responsibilities that the current design
avoids by construction.

## Goals / Non-goals

Goals:

- A capture backend that produces the same `hs_outbox`/`hs_txn` rows with the
  same commit-order semantics, so routing, batching, apply, cursors and the
  wire format are unchanged.
- Higher commit throughput than the commit-ticket ceiling where storage and
  decode capacity allow; no per-commit advisory lock in Postgres.
- Cover `TRUNCATE` and writes done under `session_replication_role = replica`
  without relying on triggers.
- Optional: nodes without logical decoding capability (or managed plans that
  forbid it) keep using triggers.

Non-goals:

- Replacing the trigger backend by default or in v1. It is an opt-in second
  backend with its own operational prerequisites.
- Capturing DDL, large objects, partitioned tables (already out of scope,
  `docs/spec.md:22`), or unlogged tables.
- Removing the commit-ticket backend for hubs (their write volume is low and
  relay uses `hs_register`; see below).

## Design

### Capture path

On a node configured with backend `logical`:

1. Set `wal_level = logical`, `max_replication_slots >= 1` (plus headroom),
   `max_wal_senders >= 1`, and create a logical replication slot with the
   built-in `pgoutput` plugin for the node's database. A publication includes
   every synced table, with column lists/row filters as needed (or the
   decoder filters by `hs_table` and routes after decode). Tables whose
   deletes/updates need the full old row use `REPLICA IDENTITY FULL`; without
   it, `pgoutput` only carries the old primary key, which is insufficient for
   `row_data` on deletes and LWW/versioned conflict detection. `REPLICA
   IDENTITY FULL` increases WAL volume for updated rows (all old columns are
   logged).
2. The node runs one replication-protocol client (pgx replication connection or
   a small output consumer; `pgoutput` is built-in, no server extension).
   It reads transactions from the slot in WAL commit order, streams tables
   into `hs_outbox` and `hs_txn` in the same local transaction, and assigns
   `commit_no` from `hs_commit_seq` **without** the commit-ticket advisory
   lock: a single decoder per database is the only writer of captured
   transactions, so sequence order is decode order. (If hub-local application
   writes also use this backend, they go through the decoder too; if a node
   mixes backends, the ordering contract must be chosen carefully.)
3. The slot advances (`confirmed_flush_lsn`) only after the corresponding
   `hs_outbox`/`hs_txn` transaction commits locally. A crash before that
   commit replays the WAL segment from the last confirmed LSN into the outbox;
   duplicate application to the outbox must be prevented by a
   `(slot, lsn)`/transaction watermark or by making outbox insert idempotent
   per decoded transaction (the reader has `hs_txn` primary key; use an
   explicit inbox/decoder state table or a reserved `commit_no` mapping).
4. Transactions that the decoder must ignore — applier writes
   (`hubsync.applying = on`), loader `TRUNCATE`/`COPY`, hub relay rows,
   backfill rows — must be identified in WAL/logical output. GUC settings are
   not in WAL. The applier/loader must emit a transactional marker such as
   `pg_logical_emit_message(true, 'hubsync', 'apply')` in its transaction and
   the decoder drops marked transactions; or a custom output plugin must
   filter them. Without this, logical decoding loops on hub-to-spoke applies
   and loads. On the hub, keeping the trigger backend for local writes and
   relay rows while only spokes use logical decoding avoids the hub loop but
   complicates mixed-channel ordering; that is an open design decision.
5. Triggers may be removed or left disabled with the logical backend, but
   `hs_block_truncate` cannot be the TRUNCATE policy if TRUNCATE must be
   captured; the decoder receives TRUNCATE messages and must synthesize
   deletes or a truncate op (which currently the wire/apply model does not
   support; apply would need to accept a table-level truncate and route it).
   Until TRUNCATE is represented in the batch model, the logical backend can
   keep a `BEFORE TRUNCATE` guard or reject TRUNCATE at apply; do not claim
   TRUNCATE sync without adding that operation end-to-end.

### Ordering comparison: commit ticket vs logical decoding

Both can deliver whole transactions in true commit order.

- **Commit ticket:** serializes the commit step per node with an advisory
  lock. Correctness is local and visible in SQL; no external slot; crash
  loses only a suffix of commit numbers (spec §5). Cost is the lock ceiling
  and per-row trigger overhead. It demands applications avoid
  `SET CONSTRAINTS ALL IMMEDIATE` and two-phase transactions
  (`docs/spec.md:531-533`).
- **Logical decoding:** the WAL commit record order is the order of commits
  written to WAL; the decoder emits transactions in that order. Writers do
  not take a Hubsync lock, so concurrent commits can overlap until WAL
  flush, removing the per-commit serialization (though a single storage flush
  still imposes an I/O ceiling). The single decoder stream is the new
  potential bottleneck: all channels/tables share one ordered stream unless
  decoded rows are split into channel writers; large transactions can spill
  to disk (`logical_decoding_work_mem`) or stream incrementally with newer
  protocol options. `pgoutput` delivers in commit order, so the decoder cannot
  skip a slow transaction without later ones waiting in WAL; long decoder
  pauses retain WAL or grow lag.

### Slots, failover and managed-service limits

- **Slot count:** one logical slot is per database (not per table or per
  channel). Each spoke database needs its own slot, so 500 spokes mean 500
  slots across their 500 databases; if several spokes share a Postgres
  cluster or a managed instance, the per-instance `max_replication_slots`
  and connector limits multiply and must be sized. The hub itself needs a
  slot only if hub-local capture uses logical decoding; hub relay rows come
  from the applier, not application triggers.
- **Slot failover before PostgreSQL 17:** logical replication slots are not
  propagated to standbys before PG17. After a primary/standby promotion the
  slot is missing or points at a timeline/LSN that cannot resume; the node
  must create a new slot, take a fresh snapshot/load, and mark the old
  position invalid. PG17 adds failover logical slots (`synced` slots with
  `pg_sync_replication_slots`) if the standby is configured as a sync standby,
  but that still constrains HA topology and managed-service support.
- **Managed-service limits:** logical decoding requires `wal_level = logical`
  and slot/walsender parameters; on RDS/Cloud SQL/Azure Flexible Server these
  may require parameter-group changes/restart, special roles
  (`rds_replication`), or may be restricted on smaller tiers. Some services
  cap slots/walsenders per instance, and cannot grant superuser or custom
  output plugins; `pgoutput` is the portable choice. Publication privileges
  and replication-connection access must be checked during preflight
  (`hubsync doctor` is the natural place, alongside its current Postgres
  version/wal_level checks).
- **`max_slot_wal_keep_size` and invalidation:** an offline or stuck node with
  a slot retains WAL. Setting `max_slot_wal_keep_size` caps that retention
  (preventing the hub/spoke disk from filling), but when the cap is exceeded
  PostgreSQL invalidates the slot (`wal_status` moves to `lost`/invalidated
  depending on version) and the decoder cannot resume from its old LSN. The
  node cannot recover the missed window from WAL; it must be forced through an
  initial load/reload, exactly like the trigger backend's `max_outbox_age`
  forced reload (`docs/spec.md:527`,
  `internal/janitor/purge.go:395-443`). This must be monitored as an alert,
  not just logged.

### Coverage: `session_replication_role` and TRUNCATE

- `session_replication_role = replica` disables normal user triggers, so the
  current backend silently loses changes written that way (risk in
  `docs/spec.md` §15). WAL still records ordinary logged-table changes, so
  logical decoding sees them. It does **not** see unlogged tables or changes
  made with `wal_level` ineffective, and DDL remains uncovered.
- `TRUNCATE` is blocked by `hs_block_truncate` in the trigger backend
  (`migrations/00003_capture_functions.sql:63-70`,
  `internal/capture/gen.go:257-259`), and a replica-role session can bypass
  that BEFORE TRUNCATE trigger too. Logical decoding can emit TRUNCATE
  messages from `pgoutput`, so it *sees* the event, but the current wire row
  model only has `I`/`U`/`D` and apply has no table-truncate operation
  (`internal/wire/types.go:31-35`, `internal/apply/apply.go:567-579`,
  `docs/spec.md:170`). Supporting it end to end requires a new batch op and
  apply semantics (ordering with row ops, filters, loader interaction). Until
  then, logical backend still needs an explicit guard or rejects TRUNCATE, and
  the design must not overstate coverage.

### Why the spec's WAL-retention argument is weak

`docs/spec.md:55` selects triggers partly because they need "no replication
slot retaining WAL during outages." That is true of the trigger backend, but
it is weak as a *decisive* argument against logical decoding:

- The trigger backend also retains state during outages: outbox rows and
  partitions grow until `max_outbox_age`, then the node is forced into a
  reload (`docs/spec.md:527`). That is outbox disk retention instead of WAL
  retention; the operational outcome (bounded retention followed by forced
  reload) is the same shape, not a categorical advantage.
- `max_slot_wal_keep_size` gives logical decoding a hard WAL-retention bound;
  invalidation forces a reload, which the product already accepts for a
  7-day offline spoke. The real tradeoff is WAL decode/disk behavior and slot
  management under failure, not "no retention ever."
- Where the trigger argument *is* strong is portability and simplicity:
  logical decoding fails on managed plans without slots/`wal_level=logical`,
  has no slot failover before PG17, and needs a decoder process/slot state
  that triggers do not. Those operational costs, not the bare phrase "WAL
  retention," are the honest reasons to keep triggers as the default.

## Wire / schema impact

- Capture backend choice stored per node in `hs_meta`/config (e.g.
  `capture_backend = triggers | logical`); `hs_table.capture_mode` remains
  row/statement for triggers; logical tables may not need capture-mode
  triggers, but `admin plan`/`capture verify` must validate backend
  compatibility.
- New decoder state tables: slot name, confirmed LSN, last decoded xid/LSN,
  `hs_logical_seen` watermark for idempotent outbox insertion, maybe a
  message marker table; hidden/control schema only.
- `hs_outbox`/`hs_txn` shape unchanged if decoder assigns `commit_no` from
  `hs_commit_seq`; wire format unchanged, which is the main compatibility win.
- TRUNCATE support, if added, changes wire row `op` (new `T`/table-truncate
  header), apply, routing filters, and loader semantics — a separate wire
  version and negotiation.
- No new dependency if using PostgreSQL's replication protocol; a `pglogrepl`
  implementation is an optional library (would need justification per
  `docs/spec.md:1013`), or small custom pgconn protocol code.

## Migration / rollout

1. Make it opt-in per node; no existing database changes behavior.
2. Preflight (`hubsync doctor`) checks `wal_level`, slot/walsender capacity,
   replication privileges, publication/table coverage and `REPLICA IDENTITY`;
   refuse or warn clearly.
3. Cutover on one node: stop writes or drain; snapshot baseline using an
   exported snapshot consistent with slot creation (create slot exporting
   snapshot, load baseline, start decode at that LSN) so there is no gap or
   overlap; create publication/slot; install decoder process; disable
   triggers; run `admin verify` and reconciliation with outbox cursor.
4. Rollback: stop decoder after confirming outbox drain, re-install triggers
   from current table state with a baseline backfill/version seed, drop slot
   (after no longer needed) and publication; this is not instantaneous and
   needs a planned drain, unlike the current trigger-only binary rollback.
5. For the hub, decide whether hub-local writes remain trigger-based. Mixed
   backends across spokes are compatible if every spoke's batches preserve
   per-node commit numbers and channels; hub-side capture stays trigger-based
   initially.

## Failure modes

- **Slot invalidated (`max_slot_wal_keep_size`/`wal_status=lost`):** force
  `needs_load`, recreate slot, reload/backfill; data between last confirmed
  LSN and reload baseline is repaired by load/backfill; alert loudly.
- **Failover before PG17:** slot lost on promotion; same forced reload path;
  with PG17 configure synced slots or accept reload.
- **Decoder crash/restart:** restart from confirmed LSN; outbox insertion must
  be idempotent per decoded transaction to avoid duplicate outbox rows; if
  duplicates are emitted, batch ranges/inserts must not double-apply (the
  outbox itself has no dedupe by xid, so watermark/transactional insert is
  required).
- **Decoder lag / WAL disk full:** decoder down keeps WAL until
  `max_slot_wal_keep_size`; alert on slot lag (`pg_wal_lsn_diff`) and slot
  inactive time; a long transaction in the application blocks decoding of
  later commits (decoding is ordered by commit), unlike the commit-ticket
  backend where an open transaction does not hold back later commits.
- **Self-capture loop:** applier/loader/relay/backfill writes decoded as new
  changes. Must filter via transactional marker/filter; if missed, infinite
  amplification and duplicate rows. Test explicitly.
- **Missing publication/table or schema change:** decoded stream lacks a
  table or columns; `schema_mismatch`/unknown table errors; DDL on publication
  tables requires `ALTER PUBLICATION`/replication identity maintenance and
  trigger/statement-mode regeneration no longer applies.
- **Two-phase transactions:** prepared transactions are not decoded the same
  way unless PG15+ two-phase decoding is enabled; a `PREPARE`/`COMMIT
  PREPARED` path can hold or lose ordering; must be disabled or explicitly
  configured/tested.
- **Permissions/managed service:** replication connection fails after
  provider change; fail closed and fall back to triggers only with operator
  action, not automatic silent backend switch (would double-capture or gap).

## Test plan

- Integration on PostgreSQL 14, 16, 17, 18 (existing CI matrix,
  `docs/spec.md:1024`): same captured outbox content as triggers for
  insert/update/delete/key-change/no-op/fidelity cases, including trivially
  identical `hs_outbox` and commit order.
- Clock/concurrency stress: multiple writers on same row; long open
  transaction; crash between outbox commit and slot confirm; restart replay
  no duplicates; prepared transactions rejected or tested; applier/loader
  marker filtering (no loop).
- Coverage: `session_replication_role=replica` writes captured; TRUNCATE
  behavior explicit (blocked or new op); unlogged table rejected/warned;
  `REPLICA IDENTITY` missing row_data fails closed.
- Slot lifecycle: `max_slot_wal_keep_size` invalidation -> forced reload;
  slot missing after simulated promotion -> reload; PG17 synced slot test
  where available; managed-like restricted role preflight.
- Throughput: commit/insert benchmark equivalent to
  `docs/benchmarks/RESULTS.md:11` on quiet target hardware, measuring decoder
  throughput, replication lag, WAL bytes, and concurrent commit rate up to
  8/32/64 workers; verify no per-commit advisory lock and compare to trigger
  ceiling.
- Rolling upgrade/rollback cutover and drain rehearsal with real processes.

## Open questions

- Is a per-node backend enough, or do some tables need logical decoding while
  others need triggers (mixed publication and trigger capture)? If mixed,
  commit-order interleaving between the two capture paths must be defined.
- How do hub-local writes and relay writes integrate with logical decoding on
  the hub: marker filtering, separate SLOT or keep hub triggers?
- What is the target PostgreSQL minimum for this backend? PG14+ per spec, but
  PG17 failover slots and two-phase streaming features differ; document
  feature matrix per version.
- Is adding a logical `TRUNCATE` op worth the wire/apply complexity, or should
  Hubsync keep forbidding TRUNCATE on synced tables even with logical decoding?
- How to reconcile physical replication/failover with logical slot state on
  managed services where `pg_sync_replication_slots` is unavailable?
- Do we want an output plugin instead of `pgoutput` to filter origin/marker
  transactions server-side and reduce network/decode cost? That adds native
  code/build per PG major and is harder to install.
- Can logical decoding be combined with the commit ticket for local hub
  ordering, or does hub remain trigger-only indefinitely?

## Alternatives (honest)

- **Keep triggers + commit ticket only (current):** portable, simple, no
  slots, already tested; capped around 1,340 commits/s on the measured host
  and bypassed by replica-role writes. For most stores the ceiling is far
  above 50 rows/s, so this remains the right default.
- **Triggers with a lightweight commit-order token instead of one lock:** for
  example a commit sequence assigned without holding the lock until commit
  risks visibility gaps (the exact failure documented in `docs/spec.md:432-438`);
  a custom deferred per-table ordering still needs a serialization point.
- **Debezium/Kafka Connect external CDC:** mature logical decoding consumers
  and slot handling, but adds Kafka/Connect infrastructure, a second data
  path and operational surface that conflicts with the single-binary
  store-and-forward model.
- **`test_decoding` plugin:** textual output, slower and less structured than
  `pgoutput`; useful only for debugging, not production.
- **Physical WAL streaming to hub:** hub receives WAL from each spoke, heavy
  WAN/replication-slot load and hub CPU, not viable at 500 spokes over
  unreliable links.
