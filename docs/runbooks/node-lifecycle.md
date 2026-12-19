# Node lifecycle

How a hub node moves between states, what each state means for sync and
outbox retention, and how to recover when a cursor no longer covers retained
data.

The state machine is defined in code in `internal/nodestate/nodestate.go`.
Console pause/resume (`internal/console/ops/spokes.go`) and admin reload
(`internal/admin/reload.go`) validate transitions through it instead of
writing arbitrary `hs_node.status` values.

## States

| State | Stored in `hs_node.status` | Meaning |
| --- | --- | --- |
| `needs_load` | yes | Registered, forced to reload, offline past `max_outbox_age` while `active`/`loading`, or resumed without a usable cursor. The next `/hello` starts a snapshot load. May still push pending local outbox batches; pulling is refused with `409 reload_required`. |
| `loading` | yes | A snapshot load is in progress. An interrupted load stays here and restarts on the next `/hello`. May still push pending local outbox batches (the loader drains loaded tables before its snapshot); pulling is refused with `409 reload_required`. |
| `active` | yes | Normal sync; the node pushes and pulls batches. |
| `blocked` | yes | Operator or failed-batch block. Sync endpoints answer `403 node_blocked`. Holds the purge floor while online within `max_outbox_age`; once offline past it, keeps status and leaves the floor. |
| `disabled` | yes | Paused by an operator from the console. Sync endpoints answer `403 node_blocked`. Holds the purge floor while online within `max_outbox_age`; once offline past it, keeps status and leaves the floor. |
| `decommissioned` | no | Terminal state after the node's hub-side rows are removed. The row is gone from `hs_node`, so it no longer holds the purge floor. |

## Transitions

| From | Allowed to |
| --- | --- |
| `needs_load` | `loading`, `disabled`, `decommissioned` |
| `loading` | `active`, `needs_load`, `blocked` |
| `active` | `needs_load`, `disabled`, `blocked`, `decommissioned` |
| `blocked` | `needs_load`, `disabled`, `decommissioned` |
| `disabled` | `needs_load`, `active`, `decommissioned` |
| `decommissioned` | none (terminal) |

Same-state transitions are idempotent. Rejected transitions return
`nodestate.ErrInvalidTransition`; console operations report this as a
conflict.

## Operator actions

- **Pause** (console `PauseSpoke`): moves the node to `disabled`. While it is
  online within `max_outbox_age`, a paused node contributes its `hs_cursor`
  rows to the purge floor, so the janitor keeps its unsent outbox partitions.
  Once offline past `max_outbox_age` it keeps `disabled` and is excluded from
  the floor by age instead of being forced to `needs_load`; Resume with a
  cursor behind purged history then selects `needs_load`.
- **Resume** (console `ResumeSpoke`): moves `disabled` to `active` only when
  every cursor exists and still covers retained history. If the node never
  loaded (no cursors), or any cursor is behind the oldest retained
  `commit_no` for its channel, Resume selects `needs_load` instead so the
  next `/hello` runs a snapshot load.
- **Reload** (`hubsync admin node reload --node N`): moves any stored state
  to `needs_load`, deletes the node's cursors and unacked batches, leaves
  acked batches in place, and clears any stale skip-drain override.
  `--skip-outbox-drain` sets `hs_meta` key
  `reload_skip_outbox_drain:<node>` for a node whose local outbox has a
  permanently failing batch that would otherwise abort every load: while the
  node is `needs_load` or `loading`, `/v1/hello` adds the `skip_outbox_drain`
  directive and the agent skips draining its local outbox for that load. A
  successful `/v1/load/finish` deletes the key so later loads drain normally;
  a normal reload or re-registration clears it too, and `/v1/hello` on an
  `active` node deletes any stale override. Old agents ignore the unknown
  directive and old hubs never send it and do not consume the key at finish
  (a newer hub's active-node hello clears a stale key left by an old hub).
- **Rewind** (`hubsync admin rewind --node N --to TS` and
  `hubsync admin rewind --local --to TS`): moves a cursor back to re-send
  retained history. When the target predates purged partitions, both modes
  clamp the cursor to the oldest retained transaction, set
  `RewindResult.Truncated`, and list the channel in `TruncatedChannels`; the
  CLI prints a warning to run `hubsync admin backfill --table T`.
- **Decommission** (console `RemoveSpoke` with confirmation): removes
  `hs_node`, cursors, batches, applied-batch rows and every node-scoped
  `hs_meta` key (`node_meta:`, `token_prev:`, `token_rotated:`,
  `token_last_used:`, `telemetry:`, `agent_version:`, `push_error:`,
  `push_skipped:`, `reload_skip_outbox_drain:`) in one transaction
  (registration of a recycled id clears the override as well). It is refused
  while the node is `loading`. A decommissioned node no longer appears in the
  purge floor or offline marking; use this only when permanently retiring the
  node.

## Snapshot load preconditions and failures

- **Preconditions:** the agent's local database has a local `hs_node` row for
  its node id (from `admin init`/registration) and its pool allows at least
  two connections. One connection holds the load transaction's
  `ACCESS EXCLUSIVE` locks on the tables being replaced while channel/cutoff/
  cursor queries and pushes run as short pool statements, so the transaction
  does not hold access-share locks on `hs_txn`/`hs_outbox`/`hs_cursor`
  through the long COPY.
- **Bounded drain:** before locking, the loader drains the loaded tables'
  channels without table locks for up to four passes, each to a fixed
  per-channel cutoff: the highest `commit_no` above the local hub cursor among
  transactions with an outbox row for a table the load will replace. After
  taking the locks it reads a new cutoff on the same basis and drains again to
  it. A channel that also carries a `store->hub`-only table keeps receiving
  application writes while the loaded table is locked, but those writes do
  not raise the cutoff and stay in the local outbox: one batch may overshoot
  the cutoff by its whole transactions, and a cursor below the cutoff with no
  ready batch is an explicit error. Loaded-table writes that commit while an
  unlocked pass runs are caught by the next pass (bounded so a continuously
  written loaded table cannot loop forever before locking); the locked drain
  only handles the residual loaded-table tail.
- **Lock timeout:** the load transaction sets `SET LOCAL lock_timeout = '2s'`
  before `LOCK TABLE ... IN ACCESS EXCLUSIVE MODE`, then resets
  `lock_timeout` to 0 once the locks are held so TRUNCATE, COPY and deferred
  constraint checks at commit are not bounded by it. A conflicting reader or
  writer on a loaded table makes the lock acquisition fail with SQLSTATE
  `55P03 lock_not_available` (retryable; the agent logs and retries on the
  next poll/hello) without truncating or changing any local row, instead of
  queueing all new queries on the loaded tables behind the load.
- **Skip drain override:** if a local outbox batch fails permanently (a batch
  blocked after `max_attempts`, a held `schema_mismatch`, or a delivery gap)
  the drain aborts every load and the node stays `needs_load`/`loading`. Use
  `hubsync admin node reload --node N --skip-outbox-drain` deliberately: the
  loader truncates and reloads the loaded tables without pushing the stuck
  local outbox. The override is consumed by `/v1/load/finish` (and cleared by
  an active-node hello, a normal reload or re-registration).
- **Skip drain loses unpushed local rows locally:** with
  `--skip-outbox-drain`, unpushed local rows of the loaded tables are
  truncated locally. Those rows stay in the spoke outbox and later reach and
  are applied to the hub once the stuck batch clears (and the hub relays them
  to other stores), but origin exclusion means the hub never sends them back
  to this spoke, so the spoke stays diverged/missing them on those tables
  until another reload/backfill or manual copy. Before using the override,
  accept that risk or back up those local rows; recover by resolving the stuck
  batch and running a normal `hubsync admin node reload --node N` (a fresh
  snapshot includes the now-pushed rows; `hubsync admin verify --table T
  --node N` confirms). If the stuck batch was skipped/discarded instead of
  delivered, those local rows are gone from the spoke and must come from a
  backup or source.

## Purge safety

The janitor drops a day only when all of these hold, and re-runs every check
inside the detach/drop transaction after taking the janitor advisory lock and
the `hs_outbox`/`hs_txn` parent locks:

- The day is at least one full UTC day in the past.
- No open transaction started before the end of the day (`min(xact_start)` in
  `pg_stat_activity`).
- No prepared transaction and no uncommitted `hs_txn` row (`commit_no` NULL)
  exists for the day.
- Every `hs_txn` row in the day is at or below the minimum `acked_no` of the
  cursor-holding store peers for its channel. The floor includes `active`
  store nodes, plus `disabled` and `blocked` store nodes while they are online
  within `max_outbox_age` (`COALESCE(last_seen, created_at) >= now -
  max_outbox_age`). `needs_load` and `loading` nodes are excluded because
  their next sync is a full snapshot load. An offline `active`/`loading` node
  past `max_outbox_age` is forced to `needs_load` and leaves the floor; an
  offline `disabled`/`blocked` node keeps its admin-set status and leaves the
  floor by the same age cutoff, so it cannot hold old partitions forever or
  be silently unblocked or resumed. A later unblock or resume with a cursor
  behind purged history is caught by the delivery-gap check, which forces a
  load.

The re-check fails closed: a new peer, cursor movement, open transaction,
prepared transaction or uncommitted row appearing between the pre-check and
the drop transaction retains the day for the next pass.

### Incomplete statistics visibility

`pg_stat_activity` hides other roles' `xact_start` unless the janitor role is
a superuser or a member of `pg_read_all_stats`. If another user's backend is
present and the janitor lacks that visibility, the purge fails closed: every
candidate day is retained with reason `pg_stat_activity_incomplete`, a WARN is
logged naming the privilege fix, and the metric
`hubsync_purge_blocked_reason{reason="pg_stat_activity_incomplete"}` is set
to 1. Grant `GRANT pg_read_all_stats TO <janitor_role>` or run the janitor
with a superuser role. Other blockers are exposed on the same metric with
normalized reasons such as `unacked`, `open_transaction`, `prepared_xact`,
`uncommitted_ticket`, `lock_timeout`, `unknown_local_group`.

## Delivery gaps

When the cutter looks at a peer and channel it checks whether the cursor sits
behind purged history:

- After a purge, the janitor records the highest purged `commit_no` per
  channel in `hs_meta` (`purge_watermark:<channel>` plus the
  `purge_watermark` sentinel). A cursor below that watermark is a gap.
- Migration `00015_purge_watermark_seed.sql` seeds the sentinel and a
  per-channel high-water baseline from existing cursors when upgrading a
  database that has cursors but no watermark: the highest `acked_no` among all
  cursor rows for the channel (all peer states count), capped at the globally
  oldest retained `commit_no` minus one and at zero. Peers below it, including
  stale, disabled, blocked and abandoned zero cursors, are behind purged
  history and must load before resuming; a caught-up high cursor is not
  false-gapped when another channel interleaves lower commit numbers. A channel
  with no cursor rows gets no key (zero), fresh databases with no cursors are
  not seeded, and an all-behind channel has no higher cursor to reveal it until
  a later purge raises the watermark. A rollback to a binary whose janitor does
  not maintain these keys can leave stale watermarks on roll-forward; clear the
  keys or reload affected peers before resuming incremental delivery (see the
  upgrade runbook).
- Before any watermark exists (fresh database before its first purge or
  manually deleted metadata), an advanced cursor (`acked_no > 0`) compares
  `acked_no + 1` with the channel's oldest retained `commit_no`, so a lower
  retained commit on another channel does not mask a gap on this one. A cursor
  still at zero or absent compares against the global oldest retained
  `commit_no` (a fresh channel with no cursor row is not treated as a gap).
  This fallback is heuristic only when the sentinel was deleted after purges.

An initial load sets the channel cursor to at least the channel's purge
watermark, so a node loaded after a purge does not immediately appear gapped.

On a gap, `Next` and `Ack` do not cut or ack an empty batch and do not advance
the cursor. They mark the peer `needs_load` and return `outbox.ErrDeliveryGap`;
the hub maps that to `409 reload_required`. Resume also selects `needs_load`
for the same condition, which catches a `disabled` or `blocked` node that was
offline past `max_outbox_age` and excluded from the purge floor before an
operator resumed or unblocked it with a stale cursor. Recover the missing
history with `hubsync admin backfill --table T` after the reload, or use
`hubsync admin rewind` if the data is still retained elsewhere.
