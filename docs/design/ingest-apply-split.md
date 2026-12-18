# Design: ingest/apply split (spool-then-apply, plane-separated pools)

Status: proposed. **Update after the hs-integration merge:** the first version
is merged: push spools and validates the body under stream deadlines before
admission (`internal/hub/push.go`, `spool.go`, `stream.go`), request classes
have separate slot limits over one pool sized by `HubConfig.DBPoolConns()`
(`internal/hub/pools.go`, `internal/config/config.go`). Durable spooling and
asynchronous apply remain proposed. Sections below that describe the
body-in-transaction push path and the `apply_workers + 8` pool describe the
code as it was when this note was written. This document describes the target end state, what that first
version already covers, and what it leaves open. It does not modify product
code.

## Problem

The hub currently couples network ingest to database apply in one HTTP
handler and one transaction:

- `handlePush` authenticates the node, acquires an admission slot for
  `(node, channel)` **before reading the body**, then streams and decompresses
  the NDJSON body straight into `Applier.Apply`
  (`internal/hub/push.go:35-103`). The slot is released only when the handler
  returns (`internal/hub/push.go:56-61`).
- `Apply` runs one transaction that inserts `hs_applied_batch`, streams the
  request body into `hs_stage` with `COPY`, checks routes, collapses/applies
  tables, writes relay rows and commits (`internal/apply/apply.go:281-432`).
  The transaction and a Postgres connection are held for the whole upload and
  apply.
- The hub process has one pool sized `apply_workers + 8` connections
  (`cmd/hubsync/hub.go:150-157`), default 16 apply workers
  (`internal/hub/push.go:29`), and a `(node, channel)` pair is strictly serial
  with a non-blocking admission check (`internal/hub/admission.go:19-44`,
  `:181-211`).
- There is no server-side read/body timeout (only `ReadHeaderTimeout` and
  `IdleTimeout`, `internal/hub/server.go:371-383`), and the agent tolerates a
  10-minute response wait because the hub answers only after apply
  (`internal/agent/client.go:10-17`).

Consequences:

- **Slow-client pinning:** a slow, stalled, or malicious spoke that trickles
  its request body holds an apply worker slot, a reserved channel slot, and a
  Postgres connection/transaction for an unbounded time. Other spokes on the
  same channel are rejected with `429 channel_busy`; a reserved channel's
  slots can be exhausted without any apply work happening.
- **Upload and apply share failure domains:** a hub apply failure/rollback
  happens while the client is still connected; a client disconnect aborts
  apply; network speed directly sets database transaction duration (lock,
  `hs_stage`, `work_mem`, connection).
- **Write amplification and lock hold:** the apply transaction begins before
  the full body is even received, so locks and snapshot/transaction state live
  across the network transfer. Relay rows and `hs_register`/commit-ticket work
  happen in the same request, extending connection hold time.
- **No durability boundary at ingest:** the agent considers a batch acked
  only after apply (or gets a retry), which is correct, but means the hub
  cannot absorb a burst of uploads independently of apply capacity.

## Goals / Non-goals

Goals:

- Make `/v1/push` a **durable ingest** operation: validate, stream to a
  bounded durable spool, acknowledge quickly, and release the ingest worker
  and connection.
- Run **apply** from the spool in a separate worker pool and database
  connection pool, preserving per-peer/channel order, whole-transaction
  batches, idempotency, channel reservations/priorities, relay and conflict
  semantics.
- Isolate slow clients, upload throughput and apply throughput; give each
  plane its own limits, timeouts, metrics and backpressure.
- Keep the wire protocol and existing agent behavior compatible enough for a
  safe rolling rollout.

Non-goals (for the first version): changing the pull path's streaming model,
moving the outbox/cursor semantics, or making the hub's spool an external
message broker. Whether spooling also solves slow pull clients is left open.

## Design

### First version checkpoint (what `hs-e-hub-resilience` already does)

Reading the in-progress worktree (not part of this branch), its first version
keeps the synchronous request/apply contract but already breaks the worst
coupling described above:

- `/v1/push` reads, decompresses and **spools the whole request body before
  taking the apply admission slot** or a database apply request slot. The
  spool is request-scoped: in memory up to about 1 MiB, then a temporary file
  in `hub.spool_dir`/`os.TempDir()`, deleted when the request ends. It is not
  a durable queue and is not shared across hub replicas.
- Stream guards bound uploads: a read watchdog enforces minimum bytes/second
  and a maximum request duration, the compressed body has its own cap, the
  decompressed body is capped and a decompression-ratio guard rejects
  expansion bombs. Pull responses get a write watchdog with minimum download
  rate and maximum duration. The request's deadline context covers apply too.
- The single hub `pgxpool` is sized for the sum of request classes plus
  background headroom, and per-class semaphores cap concurrent apply, pull
  (including ack/load), control (auth/hello/config) and admin/console database
  work, with saturation counters/gauges. This separates request classes at the
  semaphore level on top of one pool; it is not yet physically separate pools.
- Authentication gets a pre-auth failed-attempt token bucket and unknown-node
  negative cache, and agents add jitter to `Retry-After` so a fleet does not
  reconnect in lockstep.

That leaves open the rest of the end state below: the spool is not durable or
shared, apply still runs in the same HTTP request (so a client still waits for
apply and a hub/process crash during apply relies on the sync retry path),
there is no queue/backpressure between upload and apply, and a client that
stays within the minimum-rate budget can still hold an HTTP handler and temp
disk for minutes. The pull path remains a streaming read transaction with a
watchdog rather than an outbound buffer/spool. The failure semantics of early
async `accepted` are not introduced by this first version, which avoids the
open question below about agent-side ack before apply.

### End state

Two planes with independent worker pools and connection pools:

1. **Ingest plane (HTTP `/v1/push`):**
   - Authenticates and authorizes the node and channel as today; checks node
     status (`internal/hub/push.go:45-54`).
   - Enforces early quotas before reading the whole body: per-node/channel
     open-spool limit, total spool byte/row budget, body size limit
     (`wire.MaxUncompressedBody`, `internal/wire/types.go:9-13`) and an ingest
     read/idle timeout. Over quota returns `429 channel_busy` or `503
     unavailable` with `Retry-After`, not an apply slot.
   - Streams/validates the header and NDJSON rows (same strict wire decoder,
     header node/channel checks, header `row_count` check; see
     `internal/wire/codec.go:255-336`) into a **durable spool** in chunks. The
     spool may be hub Postgres tables (e.g. `hs_ingest_batch` metadata plus a
     chunked `hs_ingest_row` table) or a shared durable file/object spool
     referenced by a metadata row; it must survive hub process restart and be
     shared by all hub replicas behind the load balancer. Do not spool only
     in process memory.
   - On success (spool transaction committed) returns a success response
     quickly. For old-agent compatibility a `200` response with
     `{"result":"accepted"}` is treated by the agent as acked
     (`internal/agent/push.go:339-344`); a new agent can use a distinct
     `accepted` result/state and a capability in `/v1/hello` to wait for an
     apply result if the protocol is extended.
   - Deduplicates by `(peer, batch_id)` at ingest so a retry of the same
     batch does not duplicate spool entries; a retry of an already spooled or
     applied batch returns the current state (accepted/applied/duplicate).
     This must be a unique constraint/transaction on ingest, not just an
     in-memory map, because multiple hub replicas share the spool.

2. **Apply plane (spool consumer):**
   - A dedicated `apply_workers` pool (and its own Postgres connection pool;
     see below) claims spooled batches. Claiming is per `(node, channel)` and
     strictly serial, preserving stop-and-wait/order semantics. Channel
     priority and `reserved_workers` admission apply here, where actual DB
     work happens (`internal/hub/admission.go:19-44`), not to uploads.
   - Applies one claimed batch in one transaction using the existing applier
     logic: staging/`COPY`, route enforcement, fast/sequential/LWW apply,
     `hs_applied_batch` idempotency, relay into `hs_outbox` with
     `hs_register`/commit ticket (`internal/apply/apply.go:281-432`,
     `internal/apply/relay.go:99-176`). On commit it marks the spool entry
     applied and deletes/truncates its payload (subject to retention/audit
     policy). On duplicate it marks duplicate.
   - On apply failure, retries with the existing attempt/blocked/dead-letter
     model (`internal/outbox/cutter.go:402-419`,
     `internal/apply/deadletter.go:282-395`), holding the spool entry and
     blocking later entries for that peer/channel. Since the agent may already
     have treated the early `accepted` as a local ack, the hub must retain the
     payload until applied and let operators retry/skip from the hub side;
     this is the biggest semantic gap the first implementation must close
     (see Open questions).
   - The pull plane remains separate: `GET /v1/pull` still cuts/streams from
     the hub outbox and has its own `pullActive` per-node/channel guard
     (`internal/hub/pull.go:97-120`, `:278-294`); it should get its own
     connection/stream budget so slow pull clients do not consume apply
     connections either.

3. **Pool separation:** currently one `pgxpool` of `apply_workers + 8`
   serves HTTP handlers, apply, pull, loads, metrics, console and janitor
   (`cmd/hubsync/hub.go:150-157`, `internal/hub/server.go:182-185`). In the
   end state:
   - `ingest_pool` / ingest connections sized for concurrent uploads/spool
     writes (separate from apply workers), with per-statement/upload timeouts.
   - `apply_pool` = `apply_workers` (plus controlled headroom) used only by
     apply workers, so a burst of slow uploads, pull streams, console queries
     or loads cannot exhaust apply connections.
   - `pull_pool`/misc for pull streaming, loads (load sessions hold a
     dedicated connection and `REPEATABLE READ` snapshot,
     `internal/hub/load.go:125-160`), metrics and admin/console, each bounded
     and independently alertable. Note `apply_workers + 8` currently includes
     load snapshot connections; split ensures `max_concurrent_loads` does not
     starve apply.
   - Connection counts must be added up against Postgres
     `max_connections` (multiple hub replicas × per-replica pools).

4. **Ordering and admission details:**
   - Because stop-and-wait on the agent allows only one open batch per
     peer/channel, ingest should normally see one unacked spool entry per
     pair; it must still enforce that invariant/queue ordering if a new batch
     arrives while the prior is spooled/applying (reject or reject with
     429/409 until applied, or accept and apply strictly FIFO). Document which
     behavior the first version chooses; accepting into a FIFO spool is more
     resilient but means the agent's local cursor advances while multiple
     hub-side batches are pending.
   - Batch metadata (`hs_ingest_batch` or equivalent) needs state
     (`spooled`, `applying`, `applied`, `failed`, `blocked`), attempts,
     last_error, row/txn counts, headers, timestamps and a claim/lease column
     with heartbeat so a crashed apply worker's claim can be recovered.
   - Cleanup/retention must delete applied spool payloads promptly and bound
     failed/blocked spool growth; metrics expose spool depth, bytes, oldest
     age, ingest duration, apply queue wait, per-plane pool usage.

## Wire / schema impact

- **Wire:** `/v1/push` request is unchanged (same NDJSON header/rows, auth
  headers, compression). Response semantics change from "applied" to
  "accepted"; keep `200 {"result":"accepted"}` and add an explicit capability
  in `/v1/hello` (old hubs reject unknown hello fields, so hub-first rollout;
  see `internal/hub/hello.go:47-49`, `internal/wire/hello.go:64-107`). A future
  two-phase agent could poll `/v1/push/result?batch_id=` or use a new endpoint;
  not required for first version.
- **Schema:** new spool tables (e.g. `hs_ingest_batch`, `hs_ingest_chunk` or
  metadata + filesystem paths), plus indexes on `(peer, channel, state,
  seq)`, unique `(peer, batch_id)`. If spool is in Postgres, partition or
  aggressively delete chunks to avoid unbounded bloat and WAL amplification.
  Existing `hs_applied_batch` still guards duplicate apply. Add per-node
  spool quota config; no change to `hs_outbox`/`hs_batch` semantics.
- **Configuration:** separate ingest/apply worker counts and pool sizes, upload
  timeout, spool max bytes/rows/age, per-peer concurrent upload limit, spool
  location/backing store. Defaults must preserve current throughput.

## Migration / rollout

1. Add schema expand and config defaults; keep both paths feature-flaggable
   (`hub.ingest_spool.enabled=false`).
2. Hub-first rollout: new hub can ingest/spool with old agents (they send the
   same push body and accept `200 accepted`); old hubs do not know the spool,
   so agents must not depend on a new response field until the hub advertises
   it in `/v1/hello`.
3. Enable on a canary hub/table set; compare apply results, latency, spool
   drain, `admin verify`; ensure `hs_applied_batch` idempotency prevents
   duplicates across retries. Monitor `429`/`5xx` and spool backlog.
4. Enable for all hub replicas; keep fallback flag to apply inline if a
   deployment needs emergency rollback. Rollback with pending spooled batches
   must drain the spool first (or keep new binary until drained), because old
   hubs cannot apply spooled rows.
5. Load test with slow upload clients and restarts before defaults change.

## Failure modes

- **Hub crashes after ingest ack before apply:** spooled payload must be
  durable; another hub replica/worker claims and applies it. If the spool
  storage is lost, data is lost because the agent already acked locally — the
  durable guarantee is the core requirement; never acknowledge before durable
  commit.
- **Hub crashes mid-ingest:** partial spool rows must not be visible; commit
  metadata only after full body verified, or mark incomplete and delete on
  restart/reaper.
- **Apply worker crashes mid-apply:** transaction rolls back; spool entry
  remains and lease expires; another worker retries; idempotency handles a
  crash after commit before spool status update (applied_batch duplicate).
- **Poison batch after early accept:** agent has acked locally; hub holds
  spooled entry and blocks pair; operator retry/skip must act on hub spool and
  restore agent/hub consistency (agent might otherwise keep pushing later
  batches; hub must reject or queue them). This is a behavior change from
  today's synchronous `422`/`apply_failed` which the agent can retry itself.
- **Slow client:** held only by ingest worker/connection with timeout and
  quotas; apply workers unaffected. Still need ingest timeouts and a cap so
  many slow clients cannot exhaust ingest pool or spool disk.
- **Spool disk/Postgres fill:** bounded quotas and backpressure (`429`/`503`);
  alert on spool bytes/oldest age; don't let spool become an unbounded queue
  hiding hub outage.
- **Multiple hub replicas/LB:** spool claim must be transactional/locked
  (`FOR UPDATE SKIP LOCKED` or lease) and shared; cannot rely on process-local
  state. Ordering per `(peer, channel)` across replicas requires DB-enforced
  serialization, not in-memory locks.
- **Schema mismatch:** can be detected at ingest (unknown columns vs local
  catalog?) or left to apply; if left to apply, a held batch occupies spool
  and keeps 200 accepted semantics, so operators see held state hub-side.
  Validate or surface state clearly.
- **Duplicate push/resend after apply:** unique spool key plus
  `hs_applied_batch` returns accepted/duplicate; no double apply.
- **Cancel/shutdown:** graceful shutdown stops ingest accepting new bodies,
  drains or releases spooled entries for other replicas; in-flight ingest
  closes body and marks incomplete.

## Test plan

- Integration with slow/stalled HTTP client holding a push body open: assert
  apply workers and other channels keep working; quota/timeout eventually
  frees ingest slot; no Postgres transaction held while body trickles.
- Kill hub process (and each replica) at every boundary: after spool commit
  before response, after response before apply, during apply, after apply
  commit before spool status; assert exactly-once apply (`hs_applied_batch`)
  and convergence.
- Duplicate push of same batch id concurrently to two hub replicas: one spool
  entry, one apply, duplicate response correct.
- Ordering: two batches same peer/channel, multiple workers/replicas; apply
  strictly in order; different channels apply in parallel with reservations;
  blocked batch stops later batches for pair but not other channels.
- Poison batch: verify hub-side retry/skip and agent behavior (no silent
  divergence); dead-letter mode works from spool.
- Resource isolation: slow uploads/pulls/loads/console queries cannot starve
  apply pool or exceed pool limits; `max_connections` budget under multiple
  replicas.
- Metrics/load: spool throughput/bytes/latency, apply queue wait, ingest no
  longer counted in `hubsync_apply_duration_seconds` incorrectly; benchmark
  100/500 spokes with fsync on/quiet host (see `docs/design/scale-out.md`).

## Open questions

- **Where does the durable spool live?** Hub Postgres tables are simplest and
  shared across replicas, but duplicate row writes to Postgres add WAL/IO and
  contention with apply; shared filesystem/object store moves bytes but adds
  a new dependency and consistency/GC model. The first version's choice must
  be evaluated under write-heavy load.
- **What does `accepted` mean for failure reporting?** Today the agent owns
  retry/block on push until `200 applied`; after early accept the hub owns the
  payload. Do we need a two-phase agent protocol (ingest accept + explicit
  result) or is hub-side retry/skip/dead-letter and console visibility enough?
  How does an agent learn its channel is blocked hub-side (next push gets
  409/429?) and how does local `hs_batch` cursor state stay consistent?
- **How many batches may be accepted for one `(peer, channel)` before the
  first is applied?** Strict one-at-a-time preserves current stop-and-wait
  simplicity but limits upload/apply overlap; a bounded FIFO allows overlap
  but changes ordering/ack timing and requires agent state across batches.
- **Should the response wait for apply for small batches?** A hybrid (inline
  apply if fast, else spool) reduces latency but blurs plane separation and
  reintroduces slow-client coupling unless carefully bounded.
- **How is spool cleanup/retention defined** for applied batches (audit?),
  failed/dead-lettered batches, and schema-mismatch holds? Does it interact
  with `max_outbox_age`/reload?
- **Does pull need the same treatment?** `GET /v1/pull` streams from a
  read-only `REPEATABLE READ` transaction to the HTTP response
  (`internal/hub/pull.go:212-276`); a slow pull client can pin a connection
  and snapshot even if apply pools are isolated. Spooling outbound responses
  or writing to a temporary file/object could address it but is not in the
  first version.
- **Metrics/alerting names** for spool depth, age, ingest/apply split and
  backpressure; avoid high-cardinality labels.

## Alternatives (honest)

- **Keep synchronous push, add body/read timeouts and per-client rate limits:**
  far smaller change and mitigates the worst slow-client pinning, but still
  couples upload time to apply transaction/connection time and cannot absorb
  upload bursts independently. Good emergency mitigation before this design.
- **Spool only in process memory/temp file:** simplest code, but hub processes
  are stateless behind a load balancer and may crash/restart; acknowledging an
  agent before durable storage loses data. Not acceptable for a correctness
  boundary; local temp spool could be used only if the response still waits
  for apply (then it does not solve the split).
- **Use an external queue (Kafka/SQS/NATS):** scales ingest separately and
  decouples storage, but adds a major dependency and operational surface
  against the "all durable state in Postgres" singleton-hub model
  (`docs/spec.md:63`); hub Postgres spool fits the existing deployment and HA
  story better.
- **Keep one pool but reserve connections per plane:** cheap isolation, but
  still requires spool/durability to decouple client upload from apply
  transaction; connection separation alone does not fix slow clients holding
  application-level worker slots.
- **Apply directly in ingest using advisory locks only:** current approach;
  no new schema, already tested, but leaves the slow-client and failure-domain
  coupling.
