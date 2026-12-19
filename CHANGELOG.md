# Changelog

All notable changes to Hubsync. The release workflow publishes the
`Unreleased` section as the release notes, so keep that heading.

## Unreleased

First public version.

### Features

- Row and statement capture triggers writing to a partitioned outbox inside the
  application transaction, with a per-node commit ticket that numbers
  transactions in commit order.
- Channel `max_bytes` is enforced by the batch cutter: each `hs_txn` records
  `byte_count`, an estimate from the in-memory `pg_column_size` of captured
  row images before the fidelity merge (old plus new image for a key change;
  not compressed or wire batch size), from row and statement triggers,
  backfill and relay, and batches stop before the next transaction would pass
  `max_rows` or `max_bytes`.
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
  deleted ahead of that peer. Hard-deleting a tombstone discards the version
  fence for that key, so operators must ensure spokes are caught up and
  drained, or older unacked local outbox writes for the key resolved, before
  `--confirm`: a stale, offline or reloading store can still push such a write
  (including through the reload drain before its snapshot) and resurrect the
  deleted row (spec §8, `docs/integration.md`).
- Hub failed-auth rate limiting charges each failure atomically: the per-IP and per-(IP, node id) failure budgets are checked and one token is consumed from each in one critical section. Before, a concurrent burst of wrong-token requests could all observe a non-empty bucket before any of them recorded its failure, so the burst could produce more than the configured 30/60 `401` responses instead of `429 channel_busy` once its budget was spent. Charging still happens after token verification, so a valid current or grace token is never refused by an empty bucket; a wrong token for a known node id still costs its token lookup before the limiter answers `429`, as `docs/runbooks/limits.md` records.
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
  When more failed batches exist than the cap, Overview and Errors set
  `failed_batches_truncated`; Errors group counts and first-seen times only
  cover the newest 1000, and Overview omits the uncovered-spoke item ("without
  a failed batch record") because an uncovered spoke's batch may be older than
  the cap. The spoke detail query orders acked batches by
  `COALESCE(acked_at, created_at)` so an old-created, recently acked batch is
  not dropped from the newest 200. Before, every dead letter, every current
  failed batch and every batch a spoke ever had (including healthy acked ones
  inside the outbox retention window) were loaded for one request, so the
  admin pool and response size grew without bound with history.
- Simulator, soak driver, fuzz targets, benchmarks and a Compose smoke suite.
- CI's short simulation runs the real-Postgres simulator (`make sim-db`, 3
  seeds) against a PostgreSQL 18 service; `make sim` remains the in-memory
  skeleton.
- The simulator's I7 partition check decides which daily partitions are old
  from each database's UTC date instead of the simulated world clock (which
  stays at 2026-01-01). Before, partitions and `hs_txn` rows stamped with the
  database's current date were treated as future and skipped, so I7 passed
  without checking real old partitions.
- A relayed non-LWW table with a secondary unique or exclusion constraint now
  relays every staged row in commit-number and `seq` order instead of the
  collapsed last change per key. The hub applies such a table sequentially
  because intermediate states can matter (for example two rows swapping a
  unique value through a temporary value); collapsing dropped the intermediate
  row, so the receiving store got the final rows in an order that hit `23505`
  on the first row and blocked the channel. Before, a unique-value swap applied
  cleanly at the hub but failed on every other store that received the relay.
- A last-write-wins row relayed by the hub keeps float `-0`, a JSON null in a
  `jsonb` column and an XML declaration, as a captured row does. Before, the
  relay wrote plain `to_jsonb` of the hub's row and the other stores lost them.
- A `jsonb` primary key holding the JSON null literal is decoded as JSON null,
  not SQL NULL: batch deletes and the LWW conflict-log/relay joins match it on
  both apply paths, `admin conflicts accept` records the update op, and
  `admin lww purge-tombstones --confirm` deletes the tombstone. Before, decoding
  `pk` through `jsonb_populate_record` alone turned it into SQL NULL, so the
  delete matched no row and the LWW conflict/relay/admin paths silently found
  no row. The decode calls `hs_fx_col` only when the JSON key value is null,
  so ordinary key columns avoid the PL/pgSQL function.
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
- `admin conflicts accept` locks the current local row (`FOR UPDATE`) before
  reading its version and guards its upsert on `(updated_at, updated_by)`,
  retrying against a row inserted concurrently. Before, a concurrent local
  write or insert could commit between the unlocked read and the upsert, and
  the accepted row overwrote it with an older fresh version: the local row's
  LWW version moved backwards and diverged from the relayed accepted row.
- `admin conflicts accept` rounds its fresh `updated_at` up to one unit of the
  `updated_at` column's stored timestamp precision (1 ms for `timestamptz(3)`,
  1 s for `timestamptz(0)`) so reduced-precision columns remain strictly newer
  after storage instead of failing the version guard with "no row changed";
  the emitted outbox row carries the same precision as the stored local row
  instead of a nanosecond clock reading that the column would round. It also
  caps its retry loop at three attempts with a clear error when a conflicting
  row stays unreadable (mismatched conflict primary key or row-level security)
  instead of spinning until context cancellation. The
  apply transaction, conflict accept, backfill, purge-tombstone and capture
  install/remove transactions now pin `standard_conforming_strings = on`, so
  generated column-name string literals keep backslashes literal even when a
  session, role or database defaults it off; before, a legal identifier ending
  in a backslash caused a SQL syntax error on the accept and apply paths.
  Capture pins it per function for the same reason (`capture install`/`remove`
  for the DDL and row-mode trigger arguments parsed at create time, and
  `SET standard_conforming_strings = on` on each generated statement-mode
  function because its dollar-quoted body is parsed on first execution).
- Hub incremental pull and `admin plan` filter `EXPLAIN` now pin
  `standard_conforming_strings = on` as the first statement of their
  transactions: the outbox cutter's batch cut, count/content read and ack
  transactions, the console's spoke-detail batch lookup, and both plan
  `EXPLAIN` transactions. Before, a hub role or database defaulting it off
  made a route-filter literal such as `sku LIKE 'S\_01%'` parse as `S_01%`,
  turning the escaped underscore into a wildcard and silently streaming rows
  the route excludes to stores (and made a valid filter literal ending in a
  backslash fail `EXPLAIN` as `filter_invalid_sql`); load, verify and the admin
  transactions already pinned it.
- `admin plan`'s per-table filter `EXPLAIN` now passes the `plan-check`
  argument only when the filter references `:target` and runs with no
  arguments otherwise. Before, a route filter without `:target` on a large
  table whose first filtered column had no supporting index failed `admin
  plan` with `expected 0 arguments, got 1` instead of reporting the
  `filter_seq_scan_warning`, because the generated per-table query had no `$1`
  placeholder but was always called with one argument. Filters with `:target`
  keep binding the argument.
- `admin lww purge-tombstones` proves a retained deletion commit by decoding
  both the live tombstone candidate's primary key and the outbox `pk` to the
  table's primary-key column values (`jsonb_populate_record`, preserving a
  JSON-null `jsonb` key) instead of comparing `jsonb` text. Before, a
  `timestamptz` primary key rendered by the admin session in a different
  `TimeZone`/offset than the capturing session did not equal the outbox `pk`,
  so a provable tombstone was refused as `delete_commit_not_retained`. The
  purge transaction also pins `standard_conforming_strings = on` so quoted
  primary-key column names in the generated proof and delete statements parse
  the same regardless of session or role defaults.
- The snapshot load `X-Columns-JSON` header is pure ASCII: DEL, control and
  non-ASCII characters (including surrogate pairs above U+FFFF) are `\uXXXX`
  escaped, so valid PostgreSQL column names with those characters no longer
  fail the agent's HTTP client with a malformed-header error.
- The simulator's I6 final-row lookup and its negative-test restore helper
  decode `jsonb` primary-key columns as apply does: a key holding the JSON null
  literal is looked up, deleted and restored as JSON null, not SQL NULL. Before,
  the I6 check could report a false violation and the restore helper using
  `jsonb_populate_record` alone could match no row.
- Apply treats a primary key whose JSON text differs between sessions
  (`timestamptz` offsets, `float8` digits) as one key on the fast path, LWW and
  relay, as the sequential path always did. Before, a later delete missed its
  row or an insert plus update of one key failed with SQLSTATE 21000.
- An LWW route change reconciles its touch triggers on every node: disabling or clearing `lww` makes `admin capture install` and agent config sync remove `hs_touch` and `hs_lww_nodelete`, and `capture verify` reports leftover touch triggers on a non-LWW table as orphan triggers. Before, stale `hs_lww_nodelete` kept rejecting every hard `DELETE` on a table that was no longer last-write-wins and `capture verify` stayed clean; turning `lww` on for an existing table did not install the touch triggers on agents.
- An agent that sends plain HTTP to the hub's TLS port now reports "the hub
  speaks TLS on this port; use an https:// hub_url" instead of the bare word
  "unavailable".
- Audit log events redact any string value that holds a token-shaped run (43 or
  more URL-safe base64 characters mixing upper and lower case), whatever its
  key. A valid random token can lack a digit; about 1 in 1,500 tokens do. Long
  mixed-case identifiers or values with no separator are redacted too as
  conservative collateral. Before, only keys that name a credential were
  dropped, so a token passed under a key such as `note` was logged. Values that
  are not strings are still logged as given.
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
- DELETE capture keeps the same value-fidelity row image as INSERT and UPDATE:
  migration `00013` makes row-mode `hs_capture_row` merge the old row image
  (including the delete half of a key-changing update), and generated
  statement-mode delete functions now use the same `hs_fx_marker`/payload path.
  Before, DELETE `row_data` was plain `to_jsonb(OLD)`, so float `-0`, an XML
  declaration, a `jsonb[]` JSON-null element and a scalar `jsonb` JSON null
  were lossy for route filters and other consumers of deleted rows. Ordinary
  non-key UPDATEs still merge only the new row, so they do not pay a second
  fidelity merge. Re-run `hubsync admin capture install --all` on nodes with
  statement-mode tables after upgrading.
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
- An initial load no longer loses unpushed local writes to shared store-to-store
  tables. A node in `needs_load` or `loading` may now push its own pending local
  outbox batches while it still cannot pull. The agent first drains the loaded
  tables' channels to fixed per-channel commit cutoffs without table locks (up
  to four unlocked passes), then takes `ACCESS EXCLUSIVE` locks with a 2 s
  `lock_timeout` that is reset once the locks are held, drains again to a new
  fixed cutoff on the pool, and only then asks for the snapshot before
  truncating and copying in the same transaction. Cutoffs count only
  transactions with outbox rows for the tables the load replaces above the
  local hub cursor, so a channel shared with a busy `store->hub`-only table
  neither loops forever nor inflates the locked drain with that table's
  backlog; a conflicting lock on a loaded table fails retryably (`55P03`)
  instead of hanging, while TRUNCATE/COPY/deferred checks at commit are not
  bounded by that timeout. The cutoff/cursor queries do not stay in the load
  transaction, so janitor partition DETACH is not blocked through a long COPY.
  Before, the load truncated every returned table from a snapshot taken without
  those local writes, and the hub never echoes a row back to its origin, so the
  spoke lost them permanently.
- `hubsync admin node reload --node N --skip-outbox-drain` is an explicit
  operator escape for a permanently failing local outbox batch that would
  otherwise abort every load: while `needs_load`/`loading`, `/v1/hello` adds
  the `skip_outbox_drain` directive and the loader skips draining; load finish
  consumes the override, a normal reload or node re-registration clears it, and
  an active-node hello clears a stale key left by an older hub. Older agents
  ignore the unknown directive and older hubs never send or consume it. Using
  the override truncates unpushed local rows of the loaded tables on the spoke;
  they later reach the hub but are not sent back to their origin, so recover
  with a normal reload after resolving the stuck batch (spec section 9).
- Removing a spoke from the console also deletes its `telemetry:`,
  `agent_version:`, `push_error:`, `push_skipped:` and
  `reload_skip_outbox_drain:` `hs_meta` keys with the node row and token
  metadata. Before, those records survived and `hubsync_push_error` kept
  alerting for a removed node; re-registering the same node id inherited stale
  telemetry/error records. The metric query also joins `hs_node`, so an
  already-orphaned `push_error:` key is ignored.
- `hubsync admin backfill` applies its future-timestamp guard only when the
  table's `updated_at` column is `timestamp with time zone` (the exact LWW
  type), and compares that typed column directly. Before, any table with an
  `updated_at` column of another type (text, integer, date, `timestamp without
  time zone`) was cast from JSON text to `timestamptz`, so backfill either
  failed with a cast error or refused rows using the wrong semantics.
- `admin verify` and the snapshot loader keep legal identifiers intact:
  verify's SQL template substitution no longer rescans inserted table or
  primary-key column names (a table whose name contained `/*where*/`,
  `/*table*/` or `/*pk_expr*/` could silently compare a different relation or
  fail), and both verify read transactions pin
  `standard_conforming_strings = on` so a primary-key column containing a
  backslash hashes the same when one database or role defaults it off. The
  loader's column quoting now rejects NUL bytes instead of silently dropping
  them through pgx identifier sanitizing (which could rename a column in the
  COPY statement), and verify rejects NUL bytes in requested table names. The
  hub's per-table snapshot COPY transaction also pins
  `standard_conforming_strings = on`, so generated column-name keys and
  route-filter literals containing backslashes load unchanged when the hub
  role or database defaults it off.

- Configuration log redaction removes every password form pgx accepts. Before,
  `Config.Redacted` (also used by `String` and `slog.LogValue`) used Go's
  `net/url` and keyword parser rules that differ from libpq, so a DSN query key
  padded with raw spaces (`? password=...`, `?password =...`), an `@` before the
  first `/` that libpq reads as userinfo (`postgres://host?x=a:secret@h/db`),
  or an `sslpassword` (URL query or keyword) survived in logs. Redaction now
  follows pgx's libpq-compatible URI and keyword/value grammar, recognises a
  URL after leading whitespace or with another scheme case, and replaces the
  whole value when ambiguous raw `/` or `@` characters around userinfo
  (including any stray `@` when no userinfo was found before the first `/`),
  malformed query pairs, or any other unparseable structure could hide part of
  a password.
- `admin plan` and the console plan check no longer report a false
  `filter_invalid_sql` for a route filter with `:target` directly adjacent to
  a word, number or literal (for example `AND:target` or `1:target`). The
  table-filter `EXPLAIN` rewrite now keeps `$1::text` a separate token, as the
  runtime route and load rewrites already did; previously `AND:target` became
  `AND$1::text`, which PostgreSQL rejects.
- The pre-start agent warning about token file permissions now covers group
  read/write/execute as well as other permissions (for example mode `0040`,
  `0440` or `0640`), matching `doctor`, which already warned on group or other
  bits. Before, only world-readable files (mode bit `0004`) triggered the
  warning. `0400` and the empty `0600` init placeholder still do not warn.
- `hubsync init` writes config.yaml and the agent token placeholder through a
  mode-`0600` temporary sibling installed atomically (rename with `--force`,
  hard-link without it) and creates the token placeholder before touching an
  existing config. A failure creating the token or replacing the config no
  longer truncates or replaces the old config; a wider-mode old config no
  longer exposes the new contents between the write and `chmod 0600`.
- The legacy no-`purge_watermark` delivery-gap fallback uses an advanced
  cursor's channel oldest retained `commit_no` instead of the global oldest
  across all channels. Before, another channel retaining a lower commit number
  masked purged history on this channel, so `Next` cut and `Ack` advanced past
  transactions that were lost; a cursor at zero or absent still uses the
  global oldest, and channels with `purge_watermark:<channel>` are unchanged.
- Migration `00015_purge_watermark_seed.sql` (unreleased, edited before
  release) seeds the `purge_watermark` sentinel and a per-channel high-water
  baseline from existing sender cursors when upgrading a database that has
  cursors but no watermark: the highest `acked_no` for the channel over all
  peer states, capped at the globally oldest retained `commit_no` minus one and
  at zero. Before, a caught-up cursor on one channel could look behind its
  oldest retained commit after a legacy janitor dropped an older day without a
  watermark and another channel interleaved lower commit numbers, forcing a
  false `needs_load`/reload; seeding from the lowest cursor instead let stale,
  disabled or abandoned zero cursors drive the baseline to zero and silently
  skip purged history on resume. Low cursors below a caught-up peer now gap,
  caught-up peers do not; fresh databases with no cursors stay unseeded until
  the first exact purge, and an all-behind channel is not detectable until a
  later purge raises the watermark. A rollback to a binary whose janitor does
  not maintain watermarks can leave stale keys; clear them or reload affected
  peers before roll-forward (`docs/runbooks/upgrade.md`, spec §5,
  `docs/runbooks/node-lifecycle.md`).

- Partition creation no longer deadlocks with capture. `hs_ensure_partitions`
  (migration `00014`) now creates a day's `hs_outbox` partition before its
  `hs_txn` partition, the order in which capture locks `hs_outbox` and then
  `hs_txn` (and the order repair/purge already lock the parent tables). Before,
  when the janitor created a future day's partitions while writers ran, a
  capture transaction holding `hs_outbox` and about to lock `hs_txn` formed a
  lock cycle with `CREATE TABLE ... PARTITION OF`, and one side failed with
  `40P01 deadlock detected`.
- The agent no longer resends a store-to-hub batch that failed more than
  `max_attempts`. Before, `PushChannel` and the per-channel worker picked the
  blocked `failed` batch up again, flipped it back to `sent` with `MarkSent`,
  and posted it to the hub again on every backoff retry (so attempts kept
  growing and `admin batch retry` could no longer find it as `failed`). It now
  returns `blocked` without touching the batch until an operator runs
  `admin batch retry` or `admin batch skip`, matching the hub pull path.
- `admin plan` keeps legal table names intact in the per-table filter
  `EXPLAIN`: the quoted table identifier and the filter expression are
  substituted in one pass, so a table whose name contains placeholder-like
  text such as `{{filter}}` no longer has the filter inserted inside its
  identifier and is not falsely rejected with `filter_invalid_sql`.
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
- Migration `00016_applying_refresh_search_path.sql` hardens the applying-role
  refresh path: `hs_applying_refresh()` (SECURITY DEFINER) and the
  `hs_meta_applying_role_changed()` trigger wrapper now have a fixed
  `search_path = pg_catalog, pg_temp` and schema-qualified `public.hs_meta`,
  `public.hs_applying` and `public.hs_applying_refresh` references, keeping
  their owners, grants, signatures and behaviour. Before, `00011` created them
  with `search_path` captured from the migration session and unqualified
  object names, so a hostile or non-default migration search path could read a
  shadow `hs_meta` or create/replace `hs_applying()` in another schema.
- Capture triggers and helpers no longer resolve control objects through the
  application session's `search_path`: migration
  `00017_capture_search_path_hardening.sql` pins
  `search_path = pg_catalog, pg_temp` on the capture, touch, truncate, register
  and commit-ticket functions and schema-qualifies `public.hs_outbox`,
  `public.hs_txn`, `public.hs_commit_seq`, `public.hs_applying()`,
  `public.hs_register(...)` and the fidelity/touch helpers; the generated
  `hs_applying()` SQL body qualifies `pg_catalog.current_setting` and
  `OPERATOR(pg_catalog.=)`. Before, an application role with default `TEMP`
  privilege could create temp tables `hs_outbox`/`hs_txn` so captured rows
  committed into the wrong tables and never reached the real outbox, or put a
  schema with `hs_applying()` returning true or false before `public` in
  `search_path` to skip capture or ignore `hubsync.applying = on`. The
  generator also creates and references its per-table functions and triggers
  in `public`, schema-qualifies those control objects, pins
  `search_path = pg_catalog, public, pg_temp` on generated statement-mode
  functions (builtins first, no caller schema), and gives them
  `SET standard_conforming_strings = on` next to `SET jit = off`: their
  dollar-quoted bodies embed column, table and channel string literals parsed
  on first execution in the writing session, so
  a backslash in a column or table name used to be parsed as an escape and
  fail or corrupt the captured name under a session default of off; row-mode
  trigger arguments are parsed at `CREATE TRIGGER` time. Re-run
  `hubsync admin capture install --all` on every node after upgrading.
  Regression tests: `TestCapture_SearchPathAndTempTablesHardening`,
  `TestCapture_StandardStringsOffBackslashNames`.
- Rolling back below migration `00007` no longer leaves statement-mode trigger
  functions generated by newer releases calling dropped `hs_fx_*` helpers.
  `00007` Down keeps `hs_fx_key()`, `hs_fx_has(regclass)` and
  `hs_fx_marker(anyelement,jsonb)` as no-op pre-fidelity compatibility stubs
  (`hs_fx_has` false, `hs_fx_marker` NULL), so those triggers keep capturing
  plain `to_jsonb` rows until an old binary's `capture install` regenerates
  them; `00007` Up uses `CREATE OR REPLACE FUNCTION` and restores the real
  helpers on re-up. Before, the first statement-mode write after rolling back
  to schema 6 failed with `function hs_fx_has(regclass) does not exist`.
- `admin plan` warns (`unique_secondary`) about plain secondary unique
  indexes, including partial unique indexes (`CREATE UNIQUE INDEX`), in
  addition to unique and exclusion constraints
  (`sql/admin_plancheck_unique.sql`). The applier already takes the sequential
  path for any non-primary unique index; before, a table whose only secondary
  uniqueness came from a unique index got no plan warning. Backing indexes of
  unique and exclusion constraints are not reported twice.

### Upgrade notes

- **Purge watermark seed.** Migration `00015_purge_watermark_seed.sql` writes
  `hs_meta` keys `purge_watermark` and `purge_watermark:<channel>` when an
  upgraded database has cursors but never recorded a purge watermark, as a
  per-channel high-water baseline (highest cursor, capped at global oldest
  retained minus one). Binaries before the purge-watermark feature ignore
  these keys; releases from schema 7 onward read them and may flag peers below
  the seeded watermark as `needs_load`, which is the safe direction. If you
  roll back to a binary whose janitor does not update these keys while purging
  and then roll forward, the stored watermarks can under-report purges made
  during the rollback: clear the sentinel and channel keys (returning to the
  conservative retained-history check) or reload affected peers before
  resuming incremental delivery. See `docs/runbooks/upgrade.md`.
- **Applying refresh hardening.** Migration `00016_applying_refresh_search_path.sql`
  replaces only the definitions of `hs_applying_refresh()` and
  `hs_meta_applying_role_changed()` with a fixed safe `search_path` and
  schema-qualified public objects; owners, grants, signatures and
  `hs_applying()` behaviour are unchanged, so no capture reinstall is needed.
- **Capture search_path hardening.** Migration
  `00017_capture_search_path_hardening.sql` replaces the shared capture,
  touch, truncate, register, commit-ticket and fidelity helper definitions with
  a fixed `search_path = pg_catalog, pg_temp` and schema-qualified `public.*`
  control objects, and regenerates `hs_applying()` with
  `pg_catalog.current_setting` and `OPERATOR(pg_catalog.=)`; signatures,
  owners and behaviour are unchanged for row-mode triggers and helpers.
  Statement-mode generated functions are per table: run
  `hubsync admin capture install --all` on every node after upgrading to pick
  up the qualified references, safe `search_path`, public-qualified function
  and trigger objects, and `SET standard_conforming_strings = on`. Migration
  00017 Down restores the migration 00016 shared definitions (statement-mode
  functions stay as generated until the old binary's `capture install`), and
  migration 00009 Down also recognizes the qualified `public.hs_applying()`
  guard so rolling back below 00009 rewrites it cleanly.
- **Capture fidelity downgrade.** Migration `00007_capture_fidelity.sql` Down
  leaves no-op compatibility stubs for the three fidelity helpers referenced by
  newer statement-mode triggers; rollback below 00007 keeps statement capture
  working with pre-fidelity plain `to_jsonb` images, and re-applying 00007
  restores the real helpers.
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
- **Delete row_data fidelity.** Migration `00013` replaces `hs_capture_row` so
  row-mode deletes and the delete half of a key-changing update carry the same
  value-fidelity image as insert/update. Generated statement-mode delete
  functions embed the same change, so run `hubsync admin capture install --all`
  on every node with statement-mode tables after upgrading. Outbox rows already
  captured with lossy delete images are not rewritten.
- **LWW touch triggers.** `admin capture install` and agent config sync now
  install `hs_touch` and `hs_lww_nodelete` only while a table has an enabled
  LWW route, and remove them otherwise. After upgrading, existing stale touch
  triggers on tables without an enabled LWW route are reported by
  `capture verify` and `doctor` as `orphan_trigger` drift until you run
  `hubsync admin capture install --all` on that node.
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
- **Shared table routes.** An existing `sync.yaml` where a table has both a
  `hub->store` route and a `store->store` route whose filters differ is now
  rejected by `admin plan`, `admin apply` and the console config editor: a
  store initial load has no row origin to choose between the two filters.
  Make the normalized filters identical before applying.

### Behaviour worth knowing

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
