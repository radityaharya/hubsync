# Design: scaling past one hub

Status: proposed for analysis; no code changes. **Update after the
hs-integration merge:** push spools before admission, request classes have
separate slot limits, and the purge floor includes paused and blocked peers;
statements below about slow pushes pinning apply workers and the active-only
purge floor describe the earlier code. Line citations predate the merge. Related: ingest/apply split
(`docs/design/ingest-apply-split.md`) and the 500-spoke target in
`docs/spec.md:29`.

## Problem

The spec targets **500 spokes per hub**, 50 sustained rows/s per spoke and
100 spokes posting 130,000-row stocktakes on one night (`docs/spec.md:29-35`).
The design assumes "hub processes are stateless; all durable state is in the
hub's Postgres" (`docs/spec.md:63`, `docs/spec.md:947`). That is simple and
HA-friendly, but it puts a single PostgreSQL primary, a single hub apply worker
pool and a per-node commit-ticket lock on the hot path.

The only 100-spoke hub-apply result in the repo is not evidence of the target:

- `docs/benchmarks/RESULTS.md:13` ran 100 spokes × 130,000 rows
  (13,000,000 rows) at **8,554.1 rows/s** (MISS against 10,000 rows/s) on a
  **shared 12-vCPU host with load average 234.01/200.61/146.54**, PostgreSQL
  configured with **`fsync=off`, `synchronous_commit=off`,
  `full_page_writes=off`, `shared_buffers=256MB`**, and recorded 34,991
  `429 channel_busy` responses and p50 per-batch request latency of 240 s.
  The FIRST result row in `docs/benchmarks/TUNING.md:3-10` notes the same
  shared host produced a 1.87x baseline swing between identical runs. That run
  proves the test harness can drive load and find backpressure; it says
  essentially nothing about durable target hardware, 500 spokes, or steady
  state.

## Goals / Non-goals

Goals:

- Identify the actual serial bottlenecks of one hub, in code and in the
  database write path.
- Define what the 500-spoke benchmark must measure to answer whether one hub
  is enough and where the knee is.
- Compare two scale-out shapes: sharding by node group/site range and
  cascading hubs, with honest costs.

Non-goals:

- Implementing sharding or cascading hubs now (cascading hubs are a v1
  non-goal, `docs/spec.md:23`).
- Solving multi-hub split-brain/consistency beyond what the options require.

## Design

### What limits one hub, concretely

1. **Apply worker pool and admission.**
   - `hub.apply_workers` defaults to 16 (`internal/hub/push.go:29`,
     `internal/config/config.go:69`). Admission is non-blocking: a
     `(node, channel)` pair already in flight is rejected with `429`
     (`internal/hub/admission.go:19-44`, `:181-211`); channels get reserved
     slots and priorities; when reservations exceed workers they are scaled
     in priority order (`internal/hub/admission.go:293-355`). Total apply
     concurrency is capped at `apply_workers`.
   - One hub process has a single pgxpool of `apply_workers + 8`
     (`cmd/hubsync/hub.go:150-157`) shared by apply, pull, ingest, loads,
     metrics and the console. Loads additionally hold dedicated connections
     and a long-lived `REPEATABLE READ` snapshot transaction
     (`internal/hub/load.go:125-160`), which holds back vacuum and partition
     detaches.
   - With multiple hub replicas behind the load balancer, per-process
     `apply_workers` multiplies, but the hub database is still the single
     shared bottleneck. (Pull uses an in-process `pullActive` map per
     `(node,channel)`, `internal/hub/pull.go:116-120`, `:278-294`; with
     multiple hubs a node's pull can hit different processes, so concurrency
     control relies on DB batch uniqueness/cursor rows.)

2. **PostgreSQL write path.**
   - Every applied batch is one transaction: `hs_applied_batch` insert,
     `COPY` into `hs_stage`, apply statements (often multi-table), conflict
     logging, and relay `hs_outbox` inserts (`internal/apply/apply.go:295-432`,
     `internal/apply/relay.go:102-176`). All of that writes WAL on one primary;
     there is no write sharding and a single standby is the HA target
     (`docs/spec.md:947`).
   - Relay tables are copied into the hub outbox per batch and registered with
     `hs_register` (`sql/apply_relay_insert.sql`,
     `sql/apply_relay_register.sql`), so the hub transaction also updates
     `hs_txn`/`hs_outbox` and takes the hub commit ticket. Relay fan-out later
     reads those rows once per destination spoke via the router/outbox cut
     queries; 500 stores on a `store->store` shared table multiply storage and
     pull work by roughly the fan-out.
   - The hub commit ticket serializes **all** capturing commits on the hub
     (hub-local application writes, relay inserts from apply, backfill/relay):
     the deferred trigger takes the advisory lock and holds it until commit
     (`migrations/00003_capture_functions.sql:74-93`). Benchmarks peak at
     1,340 commits/s at 8 workers and drop to 938 at 32 workers on the loaded
     host (`docs/benchmarks/RESULTS.md:11`); large batches amortize this
     (one commit per batch, spec §5), but many small spoke batches or hub
     writes hit the ceiling. Hub apply throughput must be measured as both
     rows/s and commits/s.
   - `max_bytes` is now enforced by the batch cutter alongside `max_rows`
     (`internal/outbox/cutter.go`, `sql/outbox_cut_candidates.sql`) using the
     summed `pg_column_size` captured row images recorded in
     `hs_txn.byte_count`. Transactions captured by statement-mode functions
     generated before migration 00012 record 0 bytes until `capture install`
     regenerates them, so those batches are bounded only by `max_rows`; the
     stored outbox column's varlena header can differ slightly from the
     computed image size, which is acceptable for a soft limit.

3. **Ingest/apply coupling (slow-client pinning).** Before the ingest/apply
   split lands, a slow push occupies an apply worker slot and Postgres
   connection/transaction for the whole upload (`internal/hub/push.go:56-103`,
   `internal/apply/apply.go:281-432`); at 500 spokes this is both a
   correctness/availability risk and a throughput cap (see
   `docs/design/ingest-apply-split.md`). Pull streams hold a read-only
   transaction/connection while writing to the client
   (`internal/hub/pull.go:212-276`).

4. **Per-node work multiplies at 500 spokes.**
   - Metrics queries run every scrape (cached 5s) with per-peer/channel series
     capped at 2000 (`internal/metrics/collector.go:34-37`, cache TTL 5s),
     and peer lag/backlog SQL cross-joins peers × channels
     (`sql/metrics_peer_lag.sql`, `sql/metrics_peer_backlog.sql`). At 500
     spokes and many channels this becomes a nontrivial query/label load
     (the limits doc measured 200 registered nodes/602 series at ~38 KB
     `/metrics`, `docs/runbooks/limits.md:38`; 500 with many channels is
     larger).
   - Outbox partition purge takes a minimum `acked_no` across all active peers
     per channel (`internal/janitor/purge.go:296-345`) and detaches partitions
     with a 2s lock timeout; 500 cursors increase the cost of the minimum and
     fan-out, and a single offline-but-active peer blocks purge until
     `max_outbox_age` (`internal/janitor/purge.go:395-443`).
   - `hs_batch`/`hs_cursor`/`hs_node` row counts grow; per-poll `Next` runs on
     every pull/push poll (`internal/outbox/cutter.go:182-255`).

### What the 500-spoke benchmark must measure

A credible benchmark should be a dedicated, quiet environment and report
everything needed to reproduce it:

- **Hardware and configuration:** dedicated hub host(s) and Postgres host(s)
  with real storage, `fsync=on`, `synchronous_commit=on`, production-like
  `shared_buffers`, `max_wal_size`, `wal_compression=zstd`, and the intended
  `apply_workers`, pool sizes, channels/priorities/reserved workers, batch
  `max_rows`, and hub replica count. Record CPU model/count, RAM, storage
  type/IOPS, kernel, Go/Postgres versions, load average (must be near zero
  except the workload), and exact settings. Run at least 3 alternating
  repetitions and report medians/percentiles, with an idle baseline.
- **Workload:** 500 concurrent spokes (not 100) with both steady-state 50
  rows/s trading writes per spoke and a realistic nightly stocktake mix
  (e.g. 100 spokes × 100,000 count lines + 30,000-row adjustment posting,
  staggered over the night and also worst-case simultaneous), plus hub-owned
  catalog/price pushes, shared/relay table edits with fan-out to all stores
  (if relay is in scope), hellos/config checks, pull/ack loops and occasional
  loads. Include both compressed and uncompressed/large-row cases and
  small-transaction bursts to exercise the commit ticket.
- **Metrics to capture:** sustained rows/s and batches/s for hub ingest, hub
  apply, relay and per-spoke pulls; commit rate and `hubsync_commit_ticket_waiters`;
  per-channel p50/p95/p99 end-to-end lag and request/apply durations;
  `429 channel_busy` and `503` counts/retries; apply pool occupancy and
  queue/spool age (`hubsync_apply_workers_in_use`, `hubsync_admission_total`,
  plus new spool metrics); Postgres CPU, memory, WAL bytes/s, checkpoint
  frequency/duration, replication lag to standby, connection count, vacuum/
  table bloat, `hs_outbox`/`hs_txn`/partition sizes and purge time; hub process
  CPU/memory/GC/goroutines; disk and network throughput. Verify convergence
  with `admin verify` and assert no failed/stuck batches.
- **Phases:** ramp/spoke registration and initial loads, sustained trading
  steady state, stocktake burst, recovery/drain after the burst, spoke
  offline/reconnect and hub replica failover or Postgres failover,
  multi-hour soak (checkpoint/vacuum steady state). Test N = 50, 100, 250,
  500 to find the knee, and vary `apply_workers` (16 vs tuned) and
  `ingest/apply` split on/off. The target is meeting p95 30s `trading` and
  10,000 rows/s sustained with durable commits, not just finishing a batch
  without 429s.

Without `fsync=on`/quiet host/500 spokes/realistic mix, the current result
(`docs/benchmarks/RESULTS.md:13`) is only a harness smoke test.

### Option A: sharding by node group/site range

Split spokes (and their rows) across several **independent hubs**, each with
its own hub Postgres primary/standby and processes. A cluster/shard map maps
`node_id` (or site range/site group) to a hub shard. Each hub owns its shard's
cursors, batches, outbox, apply pool and commit ticket; total throughput scales
roughly linearly with shards until shared catalog/shared-table traffic does
not.

Design issues:

- **Routing/filtering:** spoke-owned tables naturally partition by site range
  (`site_id` key prefix) and each hub only receives/applies its shard's rows
  (`hs_route` filters already support `o.row_data->>'store_id' = :target` and
  similar, `docs/spec.md:552-560`). Hub-owned catalog/price data must be
  written/published to every shard (fan-out from HQ) or shards must proxy
  reads; `sync.yaml` config must be applied consistently to all shards;
  `config_version` and node registry become cluster-wide state.
- **Shared/relay tables:** a `store->store` shared table written by a spoke in
  shard A must reach stores in shard B. Each shard hub can relay only to its
  own stores, so cross-shard delivery needs an inter-hub relay link (a
  hub-to-hub route with origin preserved) or shared tables must live in a
  dedicated shard/central hub. Origin/route predicates must be extended to
  shard targets; naive per-shard relaying would miss other shards or create
  loops.
- **Rebalancing and failures:** moving a node or site range between shards
  requires draining its cursor/outbox or a snapshot reload on the destination
  (same machinery as `needs_load`/backfill), plus fencing writes so two
  shards do not accept the same node. A shard outage affects only its spokes,
  but cross-shard shared traffic depends on the inter-hub link. Backups, HA,
  console, monitoring and config rollout multiply by shard count.
- **Fit:** good when the workload partitions naturally by store/site and
  cross-site shared tables are small or centralized; it changes the
  "one hub" admin and failure model, and is not transparent to existing
  routes/deployment.

### Option B: cascading hubs

Add regional hubs between stores and a central hub: stores point at a
regional hub, regional hubs forward up to the central hub, and catalog/shared
data cascades down. This reduces each store's WAN distance, central hub
connection count/fan-out and lets regions absorb local spikes, while keeping
one logical central system.

Design issues:

- **Not in the current model:** `node_group` is only `hub` or `store`
  (`migrations/00001_control_tables.sql:12-18`), routes are keyed by
  `from_group`/`to_group` with only two groups (`docs/spec.md:138-146`,
  `:552-561`), and the hub is assumed to be the only relay
  (`internal/apply/relay.go:15-30`, `internal/route/predicate.go:68`). A
  hierarchy needs node/hub levels or regions, routes for hub-to-hub flows and
  loop prevention beyond `origin <> target` (an origin excluding itself does
  not stop a row bouncing between regional hubs and central; every hop
  re-captures with the original `origin` and takes the receiving hub's commit
  ticket).
- **Ordering/atomicity across hops:** each hop re-captures relay rows with
  its own `commit_no` and batches them; per-channel order is preserved
  hop-by-hop, but end-to-end latency adds a hop and each hop has its own
  commit-ticket lock, backlog, purge and failure domain. A regional hub outage
  stalls its stores' sync to central; its outbox retains rows up to
  `max_outbox_age` then forces loads. Central hub still has to apply/relay
  everything reaching it, so it does not remove the central bottleneck for
  tables central cares about; it mainly reduces spoke connections/WAN fan-out
  and distributes relay computation if regions relay to stores.
- **Loads/config:** snapshot loads must cascade (central → regional → spoke)
  or regional hubs must hold a copy of hub-owned catalog data; config
  version propagation and node registry (which node belongs to which hub)
  need hub hierarchy support; tokens/console/admin operations need to target
  the right tier.
- **Fit:** a better match for geographic WAN topology and connection fan-out
  than for single-hub write throughput; requires the most protocol/model
  change and is explicitly a v1 non-goal (`docs/spec.md:23`).

### Other ways to push one hub further

Before sharding/cascading, cheaper vertical/architecture levers: the
ingest/apply split and separate pools; tuning `apply_workers`, Postgres
buffers/WAL/checkpoint and hardware (dedicated NVMe, more cores, memory);
amortizing commits (larger batches, chunked stocktake writes); implementing
`max_bytes`; moving verification/metrics/load work off the apply pool; and
improving relay fan-out (e.g., not relaying unchanged rows, smarter shared
table partitioning). These should be measured on the benchmark above before
accepting sharding's operational complexity.

## Wire / schema impact

- This document proposes no direct wire change. Sharding needs cluster/shard
  metadata (node→shard map, per-shard config/routes, inter-hub auth/routes)
  and likely new route targets/flows; cascading hubs need a hierarchy in
  `hs_node`/`hs_route`/`hs_table` and new hub-to-hub protocol flows (the same
  `/v1/push`, `/v1/pull`, `/v1/load` can be reused if routes/levels exist, but
  loop/filter semantics and config distribution must be defined).
- A 500-spoke benchmark needs no schema change unless spool/metrics/tuning
  additions are included; it should add reproducible configuration capture
  (hardware/PG settings/workload JSON) to `docs/benchmarks/RESULTS.md`.

## Migration / rollout

- Benchmark and single-hub tuning first; only choose sharding/cascading if
  measured bottlenecks persist on target hardware after the ingest/apply
  split.
- If sharding: add shard map/config tooling, dual-run/reload before moving
  existing spokes (drain or reload; preserve `admin verify`), fence old
  shard, then cut spokes over DNS/`hub_url`; shared-table cross-shard route
  must be designed and tested before sites are split across shards.
- If cascading: introduce hierarchy as an expand schema/config step, roll
  out regional hubs before moving spokes, validate loop prevention with
  relay tests (T-ROUTE-1, `docs/spec.md:1133`) and load/restore rehearsals
  across tiers. Rollback requires draining regional outboxes and re-pointing
  spokes to the old hub; stale cursors need rewind/reload.
- Either option needs a new failure runbook: shard/hub loss, cross-tier
  outage, rebalancing, and verifying global convergence.

## Failure modes

- **Shard split-brain/wrong routing:** a node registered on two shards or a
  row routed to the wrong shard causes duplicate/missing data; enforce a
  single authoritative node→shard assignment and fencing.
- **Cross-shard shared-table stall:** one inter-hub link or shared shard
  outage blocks shared changes everywhere; failures propagate differently
  from today's single hub.
- **Cascading loops/duplicates:** a relay row bouncing between hubs or double
  delivery across tiers; origin only excludes the original node, so explicit
  path/hop/filter rules and idempotency are required. Duplicate hub applies
  are protected per receiver by `hs_applied_batch`, but spool/outbox looping
  can amplify writes.
- **Global operations fan-out:** applying `sync.yaml`, rotating tokens,
  garbage collection, backup/PITR and alerting multiply across shards/tiers;
  a partial config rollout can leave incompatible routes.
- **Single-hub benchmark misleads:** with fsync off and loaded host, tuning
  or architecture decisions are noise; insist on durable quiet-host
  measurements and document failures honestly.
- **Connection/replication limit:** 500 spokes × hub replicas × pool sizes
  can exceed Postgres `max_connections`/memory; pool separation and
  per-replica budgets are load-bearing.

## Test plan

- Build the 500-spoke benchmark harness described above (quiet durable
  Postgres, realistic mixed workload, 50/100/250/500 spokes, convergence
  checks, metrics export, multiple runs/medians). Publish raw config/results;
  only then evaluate capacity.
- For the ingests/apply split, test that pool isolation works under slow
  clients and tangled workloads; include hub restarts/LB across replicas.
- If sharding is prototyped: tests for node→shard fencing, site-range filter
  correctness, cross-shard relay with origin preservation, node move via
  drain/reload, shard loss and per-shard backup/restore; T-ROUTE tests extended
  with three hubs.
- If cascading is prototyped: three-tier loop/duplicate tests, per-hop commit
  ordering and latency, regional outage/backlog and forced reload, cascading
  snapshot load and config distribution, token/auth per tier.
- Failure/soak at 500 spokes for hours to catch WAL/checkpoint/vacuum/purge
  drift, not just burst completion.

## Open questions

- What is the real target hardware (CPU/RAM/storage/network) for hub and
  spokes, and what are actual sustained rows/s commit sizes? Without this the
  500-spoke target and 10,000 rows/s threshold cannot be verified.
- Is the expected traffic mostly spoke-owned partitioned by site (friendly to
  sharding), or heavy shared/relay traffic (needs cross-shard/cascading
  design)?
- How many spokes are expected per physical region/site, and what are link
  latencies/speeds? That determines whether cascading hubs buy more than
  sharding.
- Can the hub database be scaled vertically (bigger primary, faster storage,
  tuned Postgres) enough to serve 500 spokes? Measure before committing to
  distributed complexity.
- What is the operational budget for multiple PostgreSQL primaries/backups
  and config/registry consistency? Who owns shard rebalancing?
- Should `node_group` be extended to region/hub-tier groups, or should a
  separate topology table model hierarchy without breaking existing
  `store`/`hub` route semantics?

## Alternatives (honest)

- **Do nothing but tune and benchmark:** cheapest, and likely enough for
  many fleets; does not address a measured single-primary ceiling if the
  500-spoke benchmark shows one. The right first step.
- **Vertical scale + read replicas:** more CPU/RAM/NVMe and horizontal read
  replicas could help verify/metrics/pull reads, but hub writes, cursors,
  outbox and apply are on the primary and replicas add lag/complexity. Not a
  true write scale-out.
- **Shard by table ownership rather than site/node:** e.g., separate
  hub-owned catalog vs spoke-owned trading hubs; simpler partitioning for
  some schemas but breaks cross-table FKs within a channel and requires
  application routing; works only for clean table separations.
- **Cascading hubs with regional buffers:** best for WAN latency/fan-out and
  regional autonomy, but the largest protocol/model change and does not scale
  central apply writes; likely a v2 feature after the single-hub model is
  proven and measured.
- **Move hub state to a distributed database / queue:** could scale writes
  horizontally in principle, but contradicts the single Postgres operational
  model and HA simplicity in `docs/spec.md` §10; very high cost and risk for
  this product's scale.
