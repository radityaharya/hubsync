# Changelog

All notable changes to Hubsync. The release workflow publishes the
`Unreleased` section as the release notes, so keep that heading.

## Unreleased

First public version.

### Features

- Row and statement capture triggers writing to a partitioned outbox inside the
  application transaction, with a per-node commit ticket that numbers
  transactions in commit order.
- Spoke-initiated HTTPS sync: push, pull, ack, snapshot load, streamed NDJSON
  with zstd or gzip.
- Declarative `sync.yaml` (`admin plan` / `admin apply`): channels, tables,
  routes with filters, origin exclusion and hub relay for store-to-store data.
  `admin plan` blocks a channel remove while the hub has an open `hs_batch` or
  an unacked `hs_txn` for it, in addition to blocking while a table uses it.
- Set-based fast-path apply with sequential fallback, last-write-wins on shared
  tables with a conflict log, and dead-letter handling for poison rows. During
  dead-letter bisection only SQLSTATE class 23 failures from forcing deferred
  constraints are dead-letterable; other errors from that check abort
  bisection and roll the whole batch back to retry as in block mode.
- `admin lww purge-tombstones` keeps counting a stale disabled or blocked store
  peer unless its cursor is below the channel's `purge_watermark:<channel>`
  (which forces a delivery-gap load before incremental rows resume); missing or
  non-numeric watermarks count as 0, so the tombstone is refused rather than
  deleted ahead of that peer.
- Hub failed-auth rate limiting is atomic: the per-IP and per-(IP, node id)
  failure budgets are checked and one token is consumed from each in one
  critical section. Before, a concurrent burst of wrong-token requests could all
  observe a non-empty bucket before any of them recorded its failure, so every
  request in the burst got `401` instead of `429 channel_busy` once its budget
  was spent. Valid current or grace tokens still never consult the failure
  buckets.
- Token rotation with a grace period, TLS reload on `SIGHUP`, log scrubbing
  (no row contents are logged).
- Operations: janitor (partition creation, default-partition repair, purge),
  Prometheus metrics, alert rules and a Grafana dashboard, `hubsync doctor`,
  `hubsync status`, `admin verify`, `admin rewind`, `admin backfill`,
  `admin node reload`, `admin tables discover` and `hubsync init`.
- Web console on the hub admin listener: fleet overview, spoke detail, errors,
  conflicts, performance, config plan/apply, spoke and batch actions.
- The console Performance network table shows each spoke's `retry_rate`
  (`retries_total / attempts_total`, clamped to 0..1, null when either count
  is missing or `attempts_total` is 0) from fresh `/v1/hello` telemetry. Before,
  the row always reported `retry_rate` as not collected.
- The console Performance "slowest statements" panel says why it is empty
  (`statements_note`): extension not installed, installed but not readable
  (library missing from `shared_preload_libraries`), or no statements recorded
  yet. Before, every empty list read "pg_stat_statements not installed". The
  demo fleet now loads and creates `pg_stat_statements` on the hub database.
- A paced spoke (fresh telemetry with `paced_seconds > 0`) is counted with
  behind spokes in the Overview banner/tile/worst-behind and in-memory behind
  history, matching the Spokes page filter/counts. Before, only the Spokes page
  counted paced as behind, so Overview could report 0 behind and no worst
  spoke while the Spokes page showed paced spokes under behind.
- Console reads of growing history tables are bounded. The Errors view returns
  the newest 200 dead letters and newest 1000 failed batches, Overview groups
  at most the newest 1000 failed batches, and a spoke detail event log reads
  only batches that can produce an event (failed, or acked after at least one
  attempt), at most the newest 200, returning at most 200 newest events.
  Before, every dead letter, every current failed batch and every batch a
  spoke ever had (including healthy acked ones inside the outbox retention
  window) were loaded for one request, so the admin pool and response size grew
  without bound with history.
- Simulator, soak driver, fuzz targets, benchmarks and a Compose smoke suite.
- CI's short simulation runs the real-Postgres simulator (`make sim-db`, 3
  seeds) against a PostgreSQL 18 service; `make sim` remains the in-memory
  skeleton.
- The simulator's I7 partition check decides which daily partitions are old
  from each database's UTC date instead of the simulated world clock (which
  stays at 2026-01-01). Before, partitions and `hs_txn` rows stamped with the
  database's current date were treated as future and skipped, so I7 passed
  without checking real old partitions.
- A last-write-wins row relayed by the hub keeps float `-0`, a JSON null in a
  `jsonb` column and an XML declaration, as a captured row does. Before, the
  relay wrote plain `to_jsonb` of the hub's row and the other stores lost them.
- Environment overrides can switch between the two database URL forms:
  `HUBSYNC_DATABASE_URL` replaces a `database_url_file` from the config file
  (without reading that file), and `HUBSYNC_DATABASE_URL_FILE` replaces a
  `database_url`. Before, the other form stayed set, so loading failed with
  "exactly one of database_url and database_url_file is required" and the
  environment could not override the file. Setting both forms in the
  environment is still rejected.
- Read-only CLI commands (`status`, `admin tables discover`, `admin plan`,
  `admin verify`, `admin capture verify`, `admin migrate status`, the admin
  list/show/check commands and a dry-run `admin lww purge-tombstones`) open
  the database without creating the apply temp table `hs_stage`. Before, they
  failed with `cannot execute CREATE TABLE in a read-only transaction` on a
  read-only role or standby connection although they document that they only
  read. `admin migrate status` also reads `goose_db_version` directly instead
  of using a goose provider, which created and seeded that table when it was
  missing; on an unmigrated read-only database it failed with the same error,
  and on a writable one it created `goose_db_version` as a side effect.
- Apply treats a primary key whose JSON text differs between sessions
  (`timestamptz` offsets, `float8` digits) as one key on the fast path, LWW and
  relay, as the sequential path always did. Before, a later delete missed its
  row or an insert plus update of one key failed with SQLSTATE 21000.
- An LWW route change reconciles its touch triggers on every node: disabling or clearing `lww` makes `admin capture install` and agent config sync remove `hs_touch` and `hs_lww_nodelete`, and `capture verify` reports leftover touch triggers on a non-LWW table as orphan triggers. Before, stale `hs_lww_nodelete` kept rejecting every hard `DELETE` on a table that was no longer last-write-wins and `capture verify` stayed clean; turning `lww` on for an existing table did not install the touch triggers on agents.
- An agent that sends plain HTTP to the hub's TLS port now reports "the hub
  speaks TLS on this port; use an https:// hub_url" instead of the bare word
  "unavailable".
- Audit log events redact any string value that holds a token-shaped run (43 or
  more URL-safe base64 characters mixing upper case, lower case and a digit),
  whatever its key. Before, only keys that name a credential were dropped, so a
  token passed under a key such as `note` was logged. Values that are not
  strings are still logged as given.
- `hubsync admin capture remove --table T` removes orphan capture triggers,
  generated statement-mode functions and touch triggers for a table that still
  exists but was removed from `hs_table`, instead of failing with "table is not
  registered in hs_table"; an existing table with nothing installed is a
  successful no-op and a missing relation fails with "table does not exist".
  Before, `capture verify` and `doctor` reported `orphan_trigger` drift on such
  a table and there was no admin command to clear it.
- Changing a table's `capture_mode` and running `capture install` again (as
  the agent config reconciler and `capture install --all` do) drops the other
  mode's capture triggers before creating the new ones, and `capture remove`
  drops both modes' triggers. Before, both trigger sets stayed installed: every
  write was captured twice, `capture verify` reported `mode_mismatch`, and
  residual statement triggers rejected primary-key updates after switching
  back to row mode.
- `admin plan` rejects `statement_mode_pk_cascade` only when an outgoing
  foreign key's referential action rewrites a column of the statement-mode
  child's own primary key; an incoming action on a statement-mode referenced
  parent updates the child instead and is not rejected. For `ON UPDATE` it
  rejects `CASCADE`, `SET NULL` and `SET DEFAULT`, and for `ON DELETE` it
  rejects `SET NULL` and `SET DEFAULT` (respecting a PostgreSQL 15+ column
  list, so a list that excludes the key is allowed). `SET NULL` violates the
  key's `NOT NULL` constraint; `ON UPDATE CASCADE` and `ON UPDATE`/`ON DELETE
  SET DEFAULT` run an `UPDATE` on the child that statement-mode capture
  refuses when it changes the key (or captures as a normal update when the
  columns are outside the key). `ON DELETE CASCADE` deletes child rows and is
  captured as deletes.
- `admin node token rotate --token-file` preflights the destination before
  committing the new token hash, updates a symlink's target while keeping the
  symlink, preserves the existing file's owner and group, and falls back to an
  in-place rewrite when the directory is not writable but the existing file is
  owned by the operator. Before, a file in a non-writable directory or a
  symlinked secret failed after the DB hash rotated (losing the plaintext), and
  atomic replacement replaced symlinks and changed ownership.
- `hubsync admin backfill` applies its future-timestamp guard only when the
  table's `updated_at` column is `timestamp with time zone` (the exact LWW
  type), and compares that typed column directly. Before, any table with an
  `updated_at` column of another type (text, integer, date, `timestamp without
  time zone`) was cast from JSON text to `timestamptz`, so backfill either
  failed with a cast error or refused rows using the wrong semantics.
- The agent no longer resends a store-to-hub batch that failed more than
  `max_attempts`. Before, `PushChannel` and the per-channel worker picked the
  blocked `failed` batch up again, flipped it back to `sent` with `MarkSent`,
  and posted it to the hub again on every backoff retry (so attempts kept
  growing and `admin batch retry` could no longer find it as `failed`). It now
  returns `blocked` without touching the batch until an operator runs
  `admin batch retry` or `admin batch skip`, matching the hub pull path.
- `admin plan` warns (`unique_secondary`) about secondary exclusion
  constraints as well as unique constraints, naming the constraint kind,
  because the applier takes the sequential path for both
  (`sql/admin_plancheck_unique.sql`). Before, a secondary exclusion constraint
  was omitted from the warning.
- `admin plan`'s route-filter unknown-column check now follows
  `o.row_data`/`o.pk` through enclosing parentheses and casts (including
  `CAST(... AS ...)`) before a JSON key operator, so a filter such as
  `(o.row_data)->>'missing'` is rejected with `filter_unknown_column` instead
  of bypassing the check.
- `admin plan` warns (`unique_secondary`) about plain secondary unique
  indexes, including partial unique indexes (`CREATE UNIQUE INDEX`), in
  addition to unique and exclusion constraints
  (`sql/admin_plancheck_unique.sql`). The applier already takes the sequential
  path for any non-primary unique index; before, a table whose only secondary
  uniqueness came from a unique index got no plan warning. Backing indexes of
  unique and exclusion constraints are not reported twice.

### Upgrade notes

- **Canonical table names.** Tables are spelled as unquoted `<schema>.<relname>`
  everywhere (`hs_table`, `hs_outbox`, wire rows, `sync.yaml`, routes).
  Migration `00006` fixes row-mode capture. Statement-mode functions embed the
  name, so run `hubsync admin capture install --all` on every node after
  upgrading. Outbox rows captured under the old quoted spelling are not
  rewritten.
- **Capture fidelity.** Migration `00007` adds value-fidelity markers (jsonb
  null vs SQL NULL, float `-0`, XML declarations) and enforces the 1 MiB row
  limit in statement mode. Re-run `capture install --all` on every node, and
  upgrade the hub before spokes: an old receiver rejects a marker row with
  `schema_mismatch`.
- **Unrouted tables.** The hub applies a pushed row only if an enabled route
  sends its table from the pushing node's group to `hub`. Add the
  `store->hub` route before upgrading the hub, and run
  `hubsync admin backfill --table T` for rows captured before a route existed.
- **Schema version.** `hs_meta.schema_version` now follows the goose version on
  every `migrate up` or `down`.
- **Metrics.** `hubsync_batches_total`, `hubsync_rows_applied_total` and
  `hubsync_apply_duration_seconds` are the supported batch metrics. The older
  `hubsync_push_batches_total`, `hubsync_pull_batches_total`,
  `hubsync_apply_path_total` and `hubsync_push_duration_seconds` still work and
  are deprecated.

### Behaviour worth knowing

- The hub's apply gate admits a push only from a node whose status is `active`.
  It used to refuse `needs_load`, `loading`, `blocked` and `disabled` by name, so
  a status a later release adds would have passed.
- A request that gives up while waiting for an apply slot (its client went away)
  removes its channel's priority marker and wakes the other waiters. The marker
  used to stay for up to 2 s and turn lower-priority channels away on a pool that
  had free slots.
- Removing a spoke deletes its `epoch_floor:<id>` row in `hs_meta` too.

- A table with a non-key `GENERATED ALWAYS AS IDENTITY` column keeps the
  `INSERT ... ON CONFLICT` form on the fast path. The split `UPDATE` never
  writes that column, so a change that put NULL or a CHECK-violating value in
  it was accepted for an existing row, while the sequential path refused it.

- `admin rewind`, `admin rewind --local` and the hub's failover fence move
  unacked batches to the new epoch. A batch that was already `failed` (the
  receiver's position guard had refused it past `max_attempts`) stayed failed
  and blocked the channel until a separate `admin batch retry`, although the new
  epoch is exactly what the receiver wanted. It now goes back to `ready` with
  its attempts cleared in the same statement.

- The batch cut measures the size of 256 candidate transactions first and widens
  the window only while every candidate fits. It used to measure up to 10,000
  per cut, which on a backlog of 20 KB rows cost about 570 ms for a batch of 52
  transactions (a local run on seeded data).

- The fast upsert's `UPDATE` plus `INSERT` split is used only where it gives the
  same rows as `INSERT ... ON CONFLICT DO UPDATE`. A table with a row-level
  `BEFORE INSERT` or `BEFORE UPDATE` trigger, an application `AFTER INSERT` or
  `AFTER UPDATE` row trigger, a `CHECK` on a key or generated column, or a domain
  key column keeps the `ON CONFLICT` form; partitions and children are checked
  too. The split skipped the insert trigger
  for an existing row, inserted an extra row when an update trigger rewrote the
  key, and let `numeric` 1.0 pass a key check that 1.00 failed.

- The batch cut locks the cursor row `FOR SHARE` after it has inserted its batch
  and starts over if the cursor moved, so `admin rewind` cannot commit between
  the cut's read and its batch insert. Before, a cut that had already read the
  old cursor inserted a batch starting after the rewound cursor; its ack then
  moved the cursor forward again and undid the rewind. The lock is taken after
  the batch, not before: the first version took it first and deadlocked (40P01)
  with `Ack`, a batch skip, rewind, reload and load finish. The check covers the
  epoch as well as `acked_no`: a rewind can bump the epoch and leave `acked_no`
  where it was, which left a batch with an epoch the hub refuses.

- A snapshot load on a spoke resets its own `failed` batches to the hub to
  `ready` with attempts cleared, in the load transaction. `admin node reload`
  cleared the hub's position for the node but left the spoke's refused batch
  failed, so the channel stayed blocked until `admin batch retry` or
  `rewind --local`, while the runbook said reload recovers it.

- The janitor treats a deadlock (40P01) with a reader like a lock timeout: the
  day rolls back and is retried on the next pass instead of failing the purge.
  The pull cut locks `hs_txn` then `hs_outbox`, the janitor's detach the other
  way round; this is the likely cause of the one `detach hs_txn_...: deadlock
  detected` failure seen on PG16 CI. The test holds a reader on `hs_txn` and
  asks for `hs_outbox` while the janitor waits.

- The apply collapse groups every table by the decoded key columns, not only
  tables whose key type was known to spell one value several ways. With the
  `UPDATE ... FROM` split, an `int` key spelled `1` in one change and `"1"` in
  another left either row behind (the join keeps the first match), and a delete
  spelled `"1"` missed an insert spelled `1`, so the fast path resurrected the
  row. The sequential path was always right. Cost: about 50 ms of a 100k-row
  batch in a local SQL measurement. `apply_pk_text_unstable.sql` is gone.
  The key is decoded with its own columns only (`jsonb_to_record` with the
  catalog types and collations). The first version populated the whole table
  row from the key, so a domain `NOT NULL` or `CHECK` on a non-key column ran
  on NULL and failed every insert with 23502 or 23514; deletes decode the key
  the same way.

- The agent waits up to 10 minutes for the hub's response header so large
  batches queued behind other spokes can land.
- `POST /v1/ack` accepts `result: "failed"` so a poison hub-to-spoke batch
  blocks only its own channel.
- `hub.on_row_error` is written to `hs_meta` when the hub starts. Spokes keep
  `block` unless `agent.on_row_error` is set.
- `admin verify` pins `TimeZone` (UTC), `DateStyle`, `IntervalStyle`,
  `extra_float_digits`, `bytea_output` and `lc_monetary` in both read
  transactions, so hub and node sessions with different defaults no longer
  report false differences on timestamps, intervals, floats, bytea or money.
- `admin plan` and `admin capture install` warn about UNLOGGED tables,
  inheritance, and primary-key types that do not round-trip well
  (`timestamp`, `float`, `json`, `money`). `--strict` turns warnings into a
  non-zero exit. Partitioned tables and tables without a primary key are
  rejected.
- The agent refuses to follow an `https` to `http` redirect, so the bearer
  token is never resent in plaintext.
- Database pools recycle connections after 1 hour (5 minutes of jitter), close
  them after 15 idle minutes, health-check every 30 seconds, and use a 10 second
  connect timeout unless the DSN sets `connect_timeout`.
- The fast apply path reads the staged rows three times per batch (the table list,
  the profile scan and the key-name scan, sent as one pipelined batch) instead of
  five probes per table, so validation cost no
  longer grows with the number of tables in the batch.
- A receiver refuses a batch that re-sends a range it already applied under the
  same sender epoch (`bad_batch`, reason `position_mismatch`), so a spoke or hub
  restored from a backup can no longer overwrite newer rows with a stale re-cut
  range. Admin rewind, node reload and operator skip bump the sender's cursor
  epoch (migration 00013, `hs_peer_position`, header field `epoch`), which makes
  the deliberate re-send legal.
  The hub sends `epoch` only to agents that announce it (`X-Hubsync-Features`),
  so agents of the previous release keep pulling during a rolling upgrade.
- The apply fast path writes a table's rows as one UPDATE of the existing keys
  plus an INSERT of the keys the UPDATE did not return, in one statement, when
  the batch carries every writable column and no non-key identity column.
  `INSERT ... ON CONFLICT DO UPDATE` cost
  about 3.4 s per 100k rows on postgres:18-alpine against 0.65 to 1.0 s for the
  split; the 100k-row throughput test went from 24.9k to 78.9k rows/s locally.
- Apply sends its per-batch setup (transaction settings, deferred constraints,
  the hub's node lock, the applied-batch row, the position guard and the
  config_version read) as one pipelined batch instead of up to six round trips.
  The checks still run in the same order on the same results. On the local
  container a warm two-row batch went from 12.9 ms to about 10.3 ms (two runs
  each); large batches are unaffected, since this removes a fixed cost per batch.
- The fast path reads the staged table list, the per-table profile and the
  distinct column keys as one pipelined batch instead of three round trips. A
  warm two-row batch went from a mean of 10.3 ms to 8.8 ms on the local
  container (three runs each, 300 batches per run).
- A hub push waits up to 2 s for a free apply slot, and the auth lookup waits up
  to 2 s for a control slot, before answering `429 channel_busy`. A burst of 100
  spokes on 16 workers used to be turned away with a 1 to 2 s `retry_after_s`
  while the workers sat idle: the local hub apply benchmark (30,000 rows) read
  2.4k to 4.8k rows/s with 260 to 370 rejected requests, and now reads 39k to
  45k rows/s with none. A push for a pair that already has one in flight is
  still rejected at once. While a higher-priority channel has requests parked in
  that wait, lower-priority channels no longer take the slots they free (one
  admitted request used to clear the channel's priority marker for the rest), and
  a wait re-checks every 100 ms so an expired priority marker admits a request on
  an idle pool instead of holding it to its deadline.
- A table keyed by `bpchar` (`char(n)` or unbounded `bpchar`, where `'a' = 'a '`)
  or `timetz` is now treated like the other keys whose equal values have more
  than one spelling: staged changes are grouped by the decoded key, not its
  text. The fast path used to update the row once per spelling and keep an
  arbitrary one of them, where the sequential path keeps the last change.
- The epoch floor a rewind or a failover fence sets is now above every epoch the
  sender has handed out, open batches and both floors included. It was derived
  from the clock and the cursors only, so an open batch whose epoch was ahead of
  the clock (a clock stepped back) stayed at or above the floor and was not
  moved, and the receiver refused it as a re-cut range.
- A hub push or auth lookup whose caller left (or whose push ran out of time)
  while it waited for a slot no longer answers `429 channel_busy` with a retry
  hint; the push gets `503 unavailable` and the lookup returns the cancellation.
- A batch whose rows omit a column (a partial row) is applied with
  `INSERT ... ON CONFLICT` again. The faster `UPDATE ... FROM` form never builds
  the proposed row, so it accepted a partial row that left a `NOT NULL` or
  `CHECK` column unset on an existing key, where the sequential path fails the
  batch with 23502 or 23514. Rows that carry every writable column keep the
  faster form.
- A hub push whose node was removed while it waited on the node lock is now
  refused with `node_blocked`. It used to skip every row as unrouted, ack the
  batch and write applied-batch and position rows for a node that no longer
  exists.
- A hub push in flight while `admin node reload` runs can no longer commit after
  it and restore the position row the reload deleted: the apply transaction
  share-locks the node's `hs_node` row and re-reads its status.
- A pulled batch the position guard refuses is reported to the hub as failed, so
  it no longer stays `sent` and is re-streamed forever.
- A snapshot load on a spoke clears the position it remembered for the hub, so
  batches of the rebuilt cursor are not refused after a reload.
- `admin rewind` and `admin rewind --local` also move unacked batches and
  channels without a cursor row into the new epoch.
- The batch cutter now honours the channel's `max_bytes` (default 32 MiB),
  measured from the size of the candidate transactions (later changed to the
  text length of each row, below), so a
  channel of large rows no longer builds batches near the body cap. The NDJSON
  line limit is 8 MiB, because a 1 MiB row full of control characters expands
  about 6x in its text form and was refused on every retry at 4 MiB.
- The batch cutter measures `max_bytes` by the text length of each row (what
  goes on the wire), not the stored jsonb size: TOAST compresses repetitive rows
  to a fraction of that, so a batch could exceed the cap many times over.
- `hubsync hub` records the WAL timeline in `hs_meta` and, on the first start
  after a standby promotion, moves every send cursor to a new epoch so spokes
  accept commit ranges the promoted standby numbered below ones they already
  applied (asynchronous failover).

### Known limitations

- Row-mode capture costs about 2 to 3 times a bare single-row insert, and
  statement-mode capture about 3 times a bare 30,000-row `UPDATE`. Details are
  in [`docs/benchmarks/RESULTS.md`](docs/benchmarks/RESULTS.md).
- Hub apply measured 8,554 rows/s at 100 spokes on a shared, loaded host,
  below the 10,000 rows/s design target. Re-measure on target hardware.
- Tokens have no expiry and rotate only with `admin node token rotate`. There
  is no scheduled rotation and no node disable or delete command.
- The hub admin listener is plain HTTP and must stay on loopback or a private
  interface.
- `xml[]` columns lose an XML declaration. `capture verify` does not compare
  trigger function bodies.
- Several console fields (per-table capture latency, compression ratio,
  standby lag, hub disk) show "not collected". Chart history lives in memory
  and resets when the hub restarts.
- The web UI is embedded only when `web/` was built with `make web`.
- `hubsync doctor` TLS hints say "restart"; a `SIGHUP` reload does the same.
