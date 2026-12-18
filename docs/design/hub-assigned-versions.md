# Design: hub-assigned row versions and base-version conflict detection

Status: proposed. Supersedes wall-clock last-write-wins for shared tables in
`docs/spec.md` §8 and adds conflict detection to every synced table.

**Update after the hs-integration merge:** `hs_touch` is now monotonic
(migration 00010), the hub relays its winning row back when an incoming LWW
row loses (`internal/apply/relay.go`), far-future `updated_at` is rejected,
and the hub checks that row `origin` equals the authenticated node
(`internal/apply/ownership.go`). The behind-clock divergence and origin-trust
problems described below are fixed; skew within the bound still decides
winners, which is what this design replaces. Line citations predate the merge.

## Problem

Shared tables currently resolve conflicts with last-write-wins on
`(updated_at, updated_by)`. `hs_touch()` stamps a local write with
`clock_timestamp()` and the node id (`migrations/00004_lww.sql:6-14`), and every
node accepts an incoming row only when that pair is strictly greater than the
local pair (`internal/apply/lww.go:25-48`, `internal/apply/lww.go:246-286`).
The hub relays only rows whose incoming version took effect (`internal/apply/relay.go:24-30`,
`internal/apply/relay.go:178-215`).

That rule is not robust:

- **Clock skew picks the winner.** A node whose clock is ahead wins edits it
  did not causally make; NTP steps alter the ordering unpredictably.
- **A backwards clock can diverge permanently.** A local application write
  does not compare versions: it overwrites its own row and gets a fresh
  timestamp. If the clock moved backwards, or a transaction commits late, the
  new local version can be lower than the row's existing version. The hub then
  rejects it as `local_won` and does not relay it, while the origin keeps the
  new value; the hub will not send the old value back because it is lower than
  the origin's new one. The two nodes stay different forever.
- **Only `lww = true` tables are checked at all.** Every other table has last
  commit-order-wins with no base check. A misrouted write, a stale replay, or a
  bug in a peer can silently replace a row; the origin's trusted payload is
  the only evidence of what changed.
- **The hub trusts the sender's origin** (`internal/wire/types.go:33`,
  `internal/wire/codec.go:303`, `internal/apply/apply.go:915-923`), which is
  discussed as an open risk in `docs/spec.md` §15.

## Goals / Non-goals

Goals:

- Every accepted row change has a **hub-assigned monotonic version** that is
  comparable across nodes without clocks.
- Every captured change carries the **base version** it was written against,
  on every table, so stale or concurrent writes are detected rather than
  silently overwriting.
- Offer explicit strategies: `hub_wins`, `owner_wins`, per-column LWW, numeric
  delta, SQL resolver, and manual review queue.
- Keep the set-based apply fast path for strategies whose merge is associative
  and commutative, and fall back to the sequential path when it is not.
- Preserve whole-transaction batches, stop-and-wait, idempotent replay and
  commit-number ordering.

Non-goals:

- CRDTs, cross-row or cross-table merge rules, and automatic resolution of
  secondary unique constraints (still `apply_failed`, `docs/spec.md:812`).
- Replacing the commit ticket or the wire batch-range model.
- Making offline multi-master editing conflict-free at the business level;
  that remains an application/configuration decision.

## Design

### Version token and authority

A version is an opaque, totally ordered token assigned by the hub:
`(hub_epoch, seq)`. `hub_epoch` is a monotonically bumped integer in `hs_meta`
(on a PITR restore an operator or the restore procedure bumps it so stale
nodes cannot treat old versions as newer); `seq` comes from a hub sequence
with `CACHE 1`. Nodes never mint versions. They store the last hub version
they know for each row and send it back as the base of their next local write.

The sidecar table is keyed by `(table_name, pk)` where `pk` is the canonical
JSON object (a stored hash plus the JSON for collision checks):

```sql
CREATE TABLE hs_row_version (
  table_name text NOT NULL,
  pk          jsonb NOT NULL,
  version     bigint NOT NULL,       -- seq within hub_epoch
  hub_epoch   bigint NOT NULL,
  origin      text NOT NULL,         -- node whose change produced this version
  chain_base  bigint,                -- see "origin chains" below
  PRIMARY KEY (table_name, pk)
);
```

The alternative of an extra column on every application table avoids the
lookup but changes every application schema and leaks into `SELECT *`; the
sidecar is the chosen default and the column variant is listed under
Alternatives.

### Base capture and assignment

- **On a spoke**, the capture trigger reads the current sidecar token for the
  row before writing the outbox row. `INSERT` uses base `0`; `UPDATE`/`DELETE`
  use the stored version (or the local chain token). A key-changing `UPDATE`
  emits `D` for the old key with the old base and `I` for the new key with
  base `0` (`migrations/00003_capture_functions.sql:49-56`,
  `migrations/00007_capture_fidelity.sql:177-186`).
- **On the hub**, hub-local application writes also get a version assigned by
  a hub trigger (or the apply path for relayed writes) under the row's
  version-row lock, so hub-originated and incoming changes share one order.
- **On apply at the hub**, the applier locks the version row, compares
  `incoming.base` with the current token, applies the configured strategy if
  they differ, assigns the next `seq` for the accepted result, and writes the
  new `hs_outbox` row (for relay tables) with that version. The version lock
  is held until commit, so version order for a row matches commit visibility
  order; different keys remain concurrent.

**Origin chains.** A spoke may commit two local writes to the same row before
the hub relays the first version back to it; its sidecar still holds the old
token, so the second write would look stale. The hub therefore records the
origin of the accepted version and its chain base. A change from the same
`origin` whose base equals the chain base is an in-order continuation of that
origin's own chain and is accepted; if another origin's change was accepted in
between, the chain breaks and the change is a real conflict. Resolving this
correctly is an explicit open question below.

### Strategies

The strategy is configured per route/table (extending `hs_route` and
`sync.yaml`), with the safe default chosen per ownership class.

| Strategy | Rule | When to use |
| --- | --- | --- |
| `hub_wins` | Hub's current version (or hub-originated incoming change) wins; stale spoke change is logged and discarded | HQ-owned/shared data where the hub is authoritative; simplest deterministic policy |
| `owner_wins` | If the change's origin is the row's owner (table/route owner group or owner key in the PK), accept it; otherwise reject and log | Spoke-owned rows with a misplaced writer, hub-owned catalog, or site-scoped ownership |
| `per_column_lww` | Merge disjoint changed columns; for the same column compare each column's version token and keep the greater | Shared profiles where different fields are edited at different sites |
| `numeric_delta` | Incoming row carries delta columns; apply `local + delta` atomically and bump the row version; reject if another column is stale | Counters, stock adjustments, balances where deltas commute |
| `SQL resolver` | Call an administrator-supplied deterministic SQL expression/function `(local_row, incoming_row, base, current_version)` returning a merged row or a rejection | Known business merge rules packaged as SQL; trusted admins only, like filter expressions (`docs/spec.md:560`) |
| `manual review` | Do not apply the conflict; park the batch/transaction in a review queue with both images and base/current versions | Financial or legal rows needing a human decision |

Every conflict writes to `hs_conflict_log` (extended with strategy, base and
accepted versions) or, for `manual review`, to a review table. Losing writes
are never silent.

`manual review` interacts with the whole-transaction invariant
(`docs/spec.md:57`, `internal/apply/apply.go:281-432`): a transaction cannot be
half-applied, so a conflict parks the whole batch for that peer/channel, keeps
the open batch from being acked, and surfaces it in the console and admin
queue. The operator resolves it with a decision row; resolving re-runs the
batch under a new version or skips the transaction explicitly, which is
recorded as a skip (data loss on purpose, like `admin batch skip`).

### Fast path, associativity and commutativity

Today the fast path collapses each key to the last staged change
(`DISTINCT ON (pk) ... ORDER BY commit_no DESC, seq DESC`,
`internal/apply/fastpath.go:331-358`) and applies one set-based statement per
table. That is valid because replaying a row's changes in order and keeping the
last one gives the same final state. With versioned strategies the collapse is
valid only when the strategy's merge operation is **associative and
commutative**:

- `hub_wins` and `owner_wins`: selecting the winning version is a max over a
  fixed origin/priority order; associative and commutative.
- `per_column_lww`: component-wise max over per-column version tokens;
  associative and commutative.
- `numeric_delta`: summing deltas is associative and commutative (`SUM` over
  staged deltas per key; `NULL`/delete semantics must be defined explicitly).
- `SQL resolver`: generally not associative or commutative, and may depend on
  intermediate states. It requires the sequential path unless the resolver is
  explicitly declared and tested as AC.
- `manual review`: conflicts cannot be merged automatically; sequential
  processing is required to determine whether a conflict exists at all.

The sequential path is also still required for the existing reasons:
tables with secondary unique or exclusion constraints, differing key sets in
one table's staged rows, and the whole-batch fallback on `unique_violation`
(`internal/apply/fastpath.go:26-32`, `:91-124`, `:131-169`). A batch cannot
mix paths: a sequential parent's replayed `DELETE` could cascade away rows a
fast child wrote for a later transaction, so if any table/strategy in a batch
needs sequential, the whole batch is applied sequentially in commit order
(`internal/apply/fastpath.go:29-32`).

Base checking on the fast path must be done against the pre-batch version row
under the same version locks; if staged rows for one key carry different bases
or the strategy is non-AC/requires review, the table's fast plan is rejected
and the batch falls back to the sequential path.

### Capturing the base version in row-mode triggers: cost

`hs_capture_row` currently converts NEW/OLD with `to_jsonb`
(`migrations/00003_capture_functions.sql:37-38`;
`migrations/00007_capture_fidelity.sql:165-168`), builds the PK, and inserts
one `hs_outbox` row (plus a second for a key change) before calling
`hs_register`. It does **not** read the previous version.

Two implementation options:

1. **Sidecar lookup (chosen).** The trigger performs one indexed lookup of
   `hs_row_version` (or selects the row's version token in the same statement
   that inserts into `hs_outbox`) for every UPDATE/DELETE. That is one extra
   index probe per changed row on the application write path. Version-row
   locking belongs on the hub verify/apply path, not on the spoke trigger; the
   spoke read is a plain snapshot read. The measured row-mode capture overhead
   is already 2.443x the bare insert on a loaded host (`docs/benchmarks/RESULTS.md:9`),
   so this probe is a visible cost for hot single-row tables; transaction-local
   caching can coalesce repeated keys in one transaction.
2. **Version column on the application table.** `OLD` already carries the
   token, so the trigger cost is close to zero beyond a wider tuple and JSON
   stripping. It changes every synced application table, needs migrations and
   application agreements not to write it, and appears in `SELECT *`; it is a
   viable alternative for high-write tables.

Statement-mode triggers have transition tables rather than per-row `OLD`
records (`docs/spec.md:383-390`). They must join the transition table's keys
to `hs_row_version` in one set-based query (cheaper per row, but a join over a
large `UPDATE` or `DELETE`), and bake the version key into `hs_outbox`; this
is another reason statement mode and row mode must keep producing identical
outbox content (`docs/spec.md:410`).

## Wire / schema impact

- Migration: add `hs_row_version`, extend `hs_outbox` with `base_epoch` /
  `base_version` (and `new_epoch`/`new_version` or a single token on relay),
  extend `hs_conflict_log`, add a review table if `manual review` is enabled,
  and add strategy columns to `hs_route` (and config version bump in
  `sync.yaml`). All are expand steps; old binaries ignore nullable columns, but
  triggers and the applier must be regenerated/rolled together.
- Wire: each row line gains optional `"base"` (and, for hub-originated rows or
  relay, `"ver"`). The current row decoder rejects unknown fields
  (`internal/wire/jsonparse.go:48-64`, `internal/wire/jsonparse.go:116`,
  `internal/wire/codec.go:393-425`), so new fields must not be sent to a node
  that has not advertised support.
- `/v1/hello` version negotiation: extend `HelloRequest` with an optional
  `protocol` / `features` list (e.g. `row_versions_v1`) and `HelloResponse`
  with the hub's accepted capabilities and a `min_protocol` directive. The
  request is decoded strictly at the top level (`internal/wire/hello.go:64-107`,
  `internal/hub/hello.go:47-49`), so the **hub must roll out first**; an old
  hub would reject the unknown top-level field, exactly like the telemetry
  rollout (`docs/spec.md:672`). The agent decodes the response leniently
  (`internal/agent/agent.go:269-275`), so a new response field is safe for old
  agents, but the hub must only emit new row fields / require base versions for
  peers that advertised the feature. Until then the hub keeps legacy rows and
  legacy LWW behavior for that peer, and `admin plan` must warn/block enabling
  a versioned strategy while a peer lacks the capability.

## Migration / rollout

1. Ship the schema expand (sidecar, nullable outbox base/version columns,
   strategy columns defaulted to legacy behavior) on hub, then spokes, with
   the hub binary first as always (`docs/spec.md:952-959`).
2. Add capability reporting in `/v1/hello`; agents advertise
   `row_versions_v1` once their triggers capture base versions. Hub records
   per-node capability (could be `hs_meta` keyed by node, like
   `telemetry:<node>`).
3. Switch tables from legacy to a versioned strategy only when all peers that
   can write/read them advertise support and a baseline backfill/version seed
   has run for existing rows (base `0` for rows absent from `hs_row_version`).
   Keep `lww = true` legacy behavior available during migration.
4. Re-run capture install on every node after trigger function changes; on
   statement-mode tables regenerate generated functions (`docs/spec.md:958`).
5. Rollback: stop enabling new strategies, revert config to legacy LWW or
   keep version columns unused; old binaries ignore the sidecar and nullable
   columns, but rows captured with new base fields must not be sent to old
   receivers (capability gate).

## Failure modes

- **Hub restore/PITR:** hub epoch must be bumped; spokes with an old epoch
  cannot apply epoch-mismatched versions and must reload/rewind. Existing
  `admin rewind`/`node reload` remain the recovery path (`docs/spec.md:949`).
- **Stale base / chain bug:** rejecting a legitimate same-origin chain causes
  false conflicts; accepting too much hides concurrent edits. Test both
  directions; the chain rule must be deterministic and logged.
- **Resolver failure or non-determinism:** SQL resolver errors fail the batch
  (retry/block/dead-letter as today); a resolver with side effects or
  clock/random use breaks convergence and must be rejected by `admin plan`
  checks (similar to filter validation, `docs/spec.md:560`).
- **Manual review stalls a channel:** stop-and-wait means one parked batch
  blocks that peer/channel; other channels keep flowing. Operators need a
  visible queue, `hs_batch` state and alert.
- **Version sidecar contention:** hot shared rows serialize on the version row
  lock on the hub; this is intentional for ordering but limits single-key
  throughput, similar to the commit ticket for hot keys.
- **Wire incompatibility:** sending new fields to an old node produces
  `bad_batch`/`unknown field`; the capability gate is mandatory.
- **Lost sidecar row on a spoke** (e.g. table restored without sidecar): base
  `0` looks like a fresh insert; a restore/reload procedure must rebuild
  versions or force a load.

## Test plan

- Unit property tests: each AC strategy's merge is associative, commutative
  and idempotent; fast path equals sequential for random change sequences
  (extend T-APPLY-6, `docs/spec.md:1129`) including `numeric_delta` and
  `per_column_lww`.
- Integration: clock moved backwards on one spoke cannot diverge shared rows;
  two spokes edit the same row; three-way conflict per strategy; origin chain
  of two local writes before relay; manual-review batch parks and resolves
  without half-applying; SQL resolver rejected when non-AC/unsafe.
- Capture tests: row mode equals statement mode for base versions; key change
  emits old-key deletion base and new-key insert base; performance benchmark
  of sidecar lookup on row-mode insert (compare to 2.443x baseline in
  `docs/benchmarks/RESULTS.md:9`).
- Rolling upgrade: old hub/new agent rejected with clear message; new hub/old
  agent keeps legacy path; capability gate stops new row fields; statement
  trigger regeneration.
- Failure: hub restore bumps epoch; sidecar rebuild; `admin verify` detects
  divergent rows after induced failure.

## Open questions

- How should the origin chain rule distinguish "same spoke's consecutive
  writes" from a stale write after another origin's interleaved accepted
  change? Is `chain_base` sufficient under hub restores and reorders?
- Where should hub-local writes get their version: a hub trigger on every
  synced table, or only the applier/relay path plus a hub-owned-table trigger?
  That choice affects hub write overhead and the commit ticket interaction.
- Should the version token live in the user table (cheap `OLD` read) for
  high-write tables, with a mixed table strategy?
- What is the default strategy per ownership class, and does `manual review`
  park the whole channel (current stop-and-wait) or only that transaction
  while later batches queue behind it?
- How are existing rows seeded (base 0 plus lazy creation) and how is that
  reconciled with in-flight outbox rows during rollout?
- Should conflict logging be capped/sampled to avoid a hot misbehaving peer
  filling `hs_conflict_log`?

## Alternatives (honest)

- **Keep wall-clock LWW, require tighter NTP and detect skew:** cheapest, and
  sufficient for few shared tables when clocks are trustworthy. It does not
  fix backwards steps, local writes bypassing comparison, or silent
  overwrites on non-LWW tables; the risk stays open in `docs/spec.md` §15.
- **Lamport/HLC timestamps generated at the origin:** no hub round trip, works
  offline, but still requires clock or vector state per node and does not give
  a single authority; conflict policy still needed, and relay still drops
  losers. It is a reasonable middle ground if hub-assigned versions are too
  coupled to the hub.
- **Version column on every application table:** faster trigger capture, but
  wide schema impact and application-visible columns; sidecar was chosen to
  keep the app schema unchanged.
- **CRDTs / per-field operational transform:** solves convergence without a
  resolver for some data, but is far more than this product needs and is an
  explicit non-goal (`docs/spec.md:23`).
