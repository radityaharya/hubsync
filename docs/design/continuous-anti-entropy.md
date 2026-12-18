# Design: continuous anti-entropy verification and repair

Status: proposed. Builds on `internal/verify` and the existing manual
`hubsync admin verify` command (`docs/spec.md:850`).

## Problem

Convergence is currently checked only at the end of a smoke test, by an
operator running `admin verify`, or by the simulator's quiescence invariants
(`docs/spec.md:1080`, `docs/spec.md:1099`). The verifier is a one-shot,
on-demand full comparison (`internal/verify/verify.go:111-170`,
`internal/verify/report.go:19-56`): it opens `REPEATABLE READ READ ONLY`
transactions on both databases, hashes each table into 64 primary-key hash
buckets, and reports mismatching buckets and up to 20 differing keys
(`internal/verify/verify.go:270-365`, `sql/verify_buckets.sql`).

That leaves gaps:

- A capture bypass, an apply bug, a manual edit, an LWW divergence, or a
  partial restore can persist silently until someone runs a full scan.
- Full scans are expensive and operator-driven; there is no gradual,
  load-limited comparison by owner key range and no automatic repair path.
- `admin verify` compares hub and one node at a time; it has no per-table
  ownership model (hub-owned, spoke-owned by `site_id`, shared), no
  scheduling, no persisted history, and no repair (`cmd/hubsync/admin_verify.go:100-142`).
- Rows with hidden fidelity differences are caught only because the verifier
  folds `hs_fx_text` into the checksum when both sides have migration 00007
  (`internal/verify/verify.go:298-311`); a continuous job must keep that rule.

## Goals / Non-goals

Goals:

- Continuously verify each synced table against its owner, partitioned by
  owner key range, with bounded load and bounded reaction time.
- Detect and localize a mismatch from bucket to keys using the existing
  bucket/checksum SQL (`sql/verify_buckets.sql`, `sql/verify_bucket_keys.sql`).
- Repair automatically through the existing backfill/reload paths, or escalate
  when repair is unsafe.
- Expose metrics such as the fraction of verified rows equal and verification
  lag.
- Work with spokes that only initiate connections (no inbound HTTP to a
  spoke).

Non-goals:

- Fixing data with no authoritative owner: for shared tables repair cannot
  choose a winner until the conflict model in
  `docs/design/hub-assigned-versions.md` exists.
- Replacing backup/PITR or the existing `admin verify` command (the command
  stays the manual diagnostic).
- Detecting schema drift at the DDL level (handled by `capture verify` and
  `schema_mismatch`).

## Design

### Ownership and key ranges

Each table gets a verification plan derived from `hs_table` and routes:

- **Hub-owned tables:** owner is the hub; the full table is partitioned by
  key hash buckets (or a configured key-prefix range, e.g. `store_id`), and
  every active spoke compares its range digest with the hub's.
- **Spoke-owned tables:** owner is the origin spoke. The natural range is the
  owner key in the primary key (e.g. `(site_id, ...)` with `site_id =
  store-017`), so a spoke verifies exactly the rows it owns, and the hub
  verifies those same rows against that spoke. If the key has no site prefix,
  use a deterministic hash range assigned to the node's key space and record
  the assignment.
- **Shared/relayed tables:** the hub is the relay/acceptance point for the
  current implementation; compare every node's digest to the hub's accepted
  state until hub-assigned versions define a per-row owner. Split by hash
  range so multiple workers/nodes can compare in parallel.

This matches the ownership model in `docs/spec.md` §6 and the key rules in
§3 (multi-writer keys are globally unique; `site_id` is a common component).

### Checking protocol

`admin verify` already contains the SQL and report types; continuous checking
should reuse them instead of inventing a second checksum format.

- Add a hub-side scheduler table `hs_verify_range` keyed by
  `(table_name, range_id, owner_node)` with last checked time, last digest
  (count, md5, key low/high, maybe row count), status and generation.
- Because agents are always HTTP clients, the hub hands verification tasks to
  the agent through `/v1/hello` (or a new `/v1/verify` pull endpoint called by
  the agent): the task names table, range(s), optional `where` predicate and
  batch size/time limit. The agent computes digests locally using the same
  `sql/verify_buckets.sql`-style SQL (with `hs_fx_text`), and posts them back
  with `POST /v1/verify/report` (or a new result field on the next hello;
  a separate bounded endpoint is cleaner for large key lists).
- The hub computes its own digest for the same table/range in a bounded
  worker (its own connection pool, `statement_timeout`, `LIMIT`/time slice),
  compares with the report, and persists only digests/keys, never row values.
- Alternative topology: each spoke computes and pushes its owner-range digest
  to the hub periodically; the hub compares incrementally. The scheduler form
  is chosen because the hub controls load and can prioritize recently
  changed ranges.

### Bounded load

Continuous verification must never look like a stocktake at the hub or a
spoke. Controls:

- Verify at most `verify_max_ranges_per_cycle` ranges per node (default small,
  e.g. 4) per `poll_interval`; each query runs with a statement timeout and
  a row/time budget; use `LIMIT` per bucket or keyset pages like
  `internal/verify/verify.go:445-499`.
- Sleep between buckets and schedule into an off-peak window (config
  `verify_window`, default off-peak) for full sweeps; prioritize ranges whose
  tables had recent outbox/apply activity, and use jitter so 500 spokes do not
  scan simultaneously.
- Run in a separate, small DB pool/replica-read-only transaction so it does
  not hold apply workers; on the hub, read-only `REPEATABLE READ` queries can
  still hold back vacuum while open, so keep transactions short and one range
  per transaction.
- Admission: if hub channel backlog or DB CPU/latency is over threshold, pause
  scheduling; expose a paused-state gauge and remaining ranges.
- Do not verify every table every cycle; use a `verify_interval` per table
  class (hot tables shorter, huge append-only tables by time/key partition) and
  a rolling sweep that covers all ranges within a target period.

### Repair through backfill/reload

On mismatch the hub narrows the range to differing keys using the existing
key-diff logic (`sql/verify_bucket_keys.sql`,
`internal/verify/verify.go:349-361`, capped at `MaxDifferingKeys = 20`). Repair
then depends on the owner/direction:

- **Spoke-owned rows missing/changed on the hub:** the owner spoke re-emits
  the affected keys/ranges through normal capture/outbox as `I` rows, like a
  targeted `admin backfill` (today `admin backfill` re-emits whole tables in
  5,000-row chunks, `internal/admin/backfill.go:131-140, 260`,
  `sql/admin_backfill_chunk.sql`). Extend backfill with key-range/page filters
  so repair is bounded and idempotent; the hub applies through the normal
  ordered path and records a conflict/repair audit row.
- **Hub-owned rows missing/changed on a spoke:** the hub re-emits the
  affected keys as hub-originated rows into the hub outbox (the hub is the
  sender; route filters still apply), or for large/systemic divergence marks
  the node/table `needs_load` and runs the snapshot reload
  (`internal/hub/load.go:125-160`, `internal/agent/load.go:148-161`). A
  targeted re-emit is preferred because reload truncates and copies full
  tables in one snapshot transaction.
- **Shared tables:** repair only after choosing the hub's accepted row under
  the conflict policy; without hub-assigned versions an arbitrary repair could
  flip-flop between nodes. Until then, report and alert, or mark for manual
  review.
- **Repeated mismatch after repair:** trip a circuit breaker (for example 3
  failed repairs): stop auto-repair for that range, mark the node/table
  `verify_degraded`, and require operator action/reload; avoid a repair storm
  that copies the same rows forever.

Repairs must go through capture/applier paths so they get commit numbers,
idempotency (`hs_applied_batch`) and conflict logging; never edit target rows
directly.

### Metrics and reporting

Suggested new metrics in the `hubsync_` namespace (names are proposals, to be
added to the docs metrics table and code when implemented; written without
the prefix here so the docs freshness check only sees implemented names):

- `verify_ranges_verified_total{table,result}` — ranges checked, result
  equal/diff/error.
- `verify_rows_verified_total{table}` and
  `verify_rows_equal_total{table}` — enables "fraction of rows verified
  equal" as a ratio, alongside a gauge `verify_equal_ratio{table,node}`.
- `verify_oldest_unchecked_seconds{table,node}` — coverage lag.
- `verify_repairs_total{table,result}` and `verify_repair_rows_total{table}`.
- `verify_mismatches{table,node}` gauge for open mismatches.
- `verify_paused` and `verify_duration_seconds{table}`.

The console/`admin verify` can show a persisted report and the last successful
sweep per table.

## Wire / schema impact

- Schema: `hs_verify_range` (or `hs_verify_state`), `hs_verify_mismatch` with
  table, range, keys (JSON), detected_at, status, repair attempts, last
  result; hashes are sha256/md5 only, no row contents.
- Wire: new `/v1/verify` pull endpoint (agent-initiated GET, same auth and
  backpressure patterns as `/v1/pull`) and `/v1/verify/report` POST (or result
  embedded in hello with strict size limits). Because agents initiate all
  connections, the hub must queue tasks per node and the agent polls them in
  its normal cycle. Version negotiation follows the existing hub-first rule:
  old hubs reject unknown hello fields; a new endpoint is additive and old
  agents simply never call it, so the hub must not expect reports until the
  agent advertises the capability in `/v1/hello` (`internal/wire/hello.go:12-20`,
  `internal/hub/hello.go:47-49`).
- `admin verify` output/report types can be reused for the persisted report;
  no change to its exit codes.

## Migration / rollout

1. Add schema tables and a disabled-by-default `hub.verify` config block
   (enabled false initially; per-table `verify_interval`, range size, window).
2. Hub upgrade first; agents advertise `verify_v1` in hello. Scheduler only
   sends tasks to capable agents; others keep manual `admin verify`.
3. Enable for a canary table on one spoke, observe query duration/load and
   metric false positives, then roll out incrementally with `verify_window`
   and small range budgets.
4. Enable repair only after conflict semantics are settled (especially shared
   tables) and after targeted backfill key filters exist; start with alert
   only, then repair hub-owned/spoke-owned tables, then shared.
5. Rollback: disable scheduler config; no data path depends on it, tables and
   metrics remain harmless.

## Failure modes

- **Verification query on a huge table** stalls a spoke or holds vacuum:
  timeout, page size, range cap and off-peak scheduling; one range per
  transaction; cancel on shutdown.
- **False mismatch because snapshots are not comparable while writes flow:**
  both sides are read at different times; a row changing during the scan can
  produce a temporary diff. Use a "verify then recheck after a quiet/settle
  interval" rule or compare at a consistent boundary/version; repairs must be
  idempotent and rate-limited so transient mismatches do not cause repair
  storms.
- **Repair loop / split brain:** circuit breaker and mismatch escalation; for
  shared tables no automatic repair until version conflict policy is in place.
- **Hub restore rewinds data:** verification will detect many mismatched
  ranges; suppress auto-repair and follow the restore runbook
  (`docs/runbooks/hub-restore.md`) rather than blindly repairing.
- **Malicious/buggy agent reports false digests:** reports are data, not
  proof; optionally have hub recompute keys itself before repair? The hub can
  always compare against the owner; a compromised owner can lie either way —
  the origin-trust risk remains.
- **Load on 500 spokes:** scheduler must cap total ranges/second and use
  jitter; otherwise it recreates the stocktake burst problem the design is
  meant to avoid.
- **Stale agent lacks `hs_fx_text`:** fall back to the same compatibility
  choice as `internal/verify/verify.go:298-311` (compare without fidelity
  text) and flag the node as unverifiable for fidelity-sensitive tables.

## Test plan

- Reuse/extend `internal/verify` unit/integration tests for range scheduling,
  bucket->key narrowing, and checksum compatibility.
- Integration with two databases: insert/update/delete on one side, run one
  scheduler cycle, assert range mismatch detection, key listing, targeted
  repair, post-repair equality, and `hs_verify_mismatch` audit.
- Fidelity: jsonb null, float -0, XML declaration differences detected only
  with `hs_fx_text`, matching `docs/runbooks/limits.md:30` cases.
- Load: benchmark verification on 1M-row table with small range budget;
  assert query latency and hub/spoke CPU impact under concurrent trading
  writes; measure with 100/500 virtual spokes and verify scheduler pacing.
- Failure injection: pause during scan, cancel context mid-range, schema
  mismatch, node offline/return, repeated mismatch circuit breaker, restore
  suppression.
- Metrics: ratio/fraction math, no row contents in reports/logs, bounded
  label cardinality.

## Open questions

- What is the target verification interval per table class, and what fraction
  of rows must be verified per day? Is "all rows weekly" enough for stocktake,
  or must trading tables verify faster?
- For shared tables, what is authoritative before hub-assigned versions ship,
  and should repair wait for that design?
- Should verification run on a read replica or on the primary? A replica
  reduces primary load but lags and cannot compare exact current state; on a
  spoke, a dedicated verification connection is probably needed.
- How large may the report/keys payload be, and how should a huge diverge
  (whole table lost) transition to reload instead of key-by-key repair?
- Do we need signed/attested reports, or is an authenticated node's report
  trusted (origin trust)?
- Is `md5` over `row_json::text || fx_text` acceptable, or should hashing
  move to a stronger/canonical encoding?

## Alternatives (honest)

- **Manual/periodic `admin verify`:** no protocol or schema change, already
  implemented; but it is operator-driven, unthrottled full scans, and does not
  repair. Good as a fallback and for the smoke suite.
- **Full-table periodic diff/checksums:** simpler than range scheduling, but
  O(table) every period on every spoke does not fit 500 spokes and large
  tables; bucket scheduling is the point of this design.
- **Change-stream audit only (no scans):** cheap in steady state and could
  detect missing/mismatched apply events by comparing sequence numbers, but
  cannot detect bypass, manual edits, capture bypass, or data lost outside the
  stream; periodic range checksums are the backstop.
- **Row-version Merkle tree:** with hub-assigned row versions, a hash of
  version keys per range could replace scanning row contents and only fetch
  changed rows; it depends on design 2a and is more efficient once versions
  exist, but does not detect corruption of row contents without hashing the
  row as well.
- **External Debezium/Kafka reconciliation:** more moving parts and a second
  source of truth; not appropriate for this deployment model.
