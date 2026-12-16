# Changelog

All notable changes to Hubsync. Generated from git history by `scripts/gen-changelog.sh`; do not edit the Unreleased section by hand.

## Unreleased

### M0 — Foundations and test harness

- M0-00: scaffold, agents, playbook, task board
- M0-05: CI pipeline
- M0-04: Dockerfile, compose stack, demo POS seed
- M0-01: internal/config
- M0-02: migrations and db.Migrate (advisor approved); go.mod conflict resolved as union, go mod tidy
- M0-11: internal/syncconf pure part (advisor approved); go.mod conflict resolved as union, go mod tidy
- M0-10: internal/sim skeleton
- M0-06: db pool, InTx, logging
- M0-03: internal/wire (advisor approved after 3 review rounds)
- M0-08b: internal/agent hello loop, backoff, HTTP client
- M0-08c: internal/admin, config path, admin CLI
- M0-08a: internal/hub (advisor reviewed, findings fixed)
- M0-08d: hub and agent subcommands
- M0-07: in-process harness and M0 gate test
- M0-09: smoke suite skeleton
- M0-lint: golangci-lint clean (errcheck, gosec), test-only exclusions

### M1 — Capture, ordering and spoke-to-hub push

- M1-bench: capture overhead and commit ticket benchmarks (measured, spec 15% target NOT met on this host)
- M1-admininit: admin init, hs_meta, self node row, CaptureInstaller interface
- M1-outbox
- M1-apply
- M1-capgen
- M1-janitor: partition creation and DEFAULT repair
- M1-push: hub POST /v1/push
- M1-capwire: admin capture install/verify/remove and T-CAP suite
- M1-apply-transient: transient DB errors are retryable (503), not apply_failed
- M1-agentpush: agent push loop
- M1-adminapply: admin plan/apply for sync.yaml
- M1-janitor-conc: janitor concurrency tests and lock-order deadlock fix
- M1-sharedpg: shared Postgres for integration tests (HS_PG_DSN, make itest-shared)
- M1-agentworkers + M1-stocktake: per-channel push workers, bulk and fault tests

### M2 — Channels, hub-to-spoke, routing and load

- M2-plancheck: database checks in admin plan/apply
- M2-route: predicate builder and Router
- M2-config: /v1/config, agent config sync, config_changed
- M2-fastapply: set-based fast path apply with sequential fallback (6x, 12.5k rows/s)
- M2-backfill: admin backfill and node reload
- M2-pull: hub pull/ack and agent pull loop
- M2-load: snapshot load (begin/table/finish) and agent load flow
- M2-explain: filter EXPLAIN and LWW column checks in admin plan
- M2-metrics: hub collector (outbox, lag, backlog, last seen, ticket waiters) and clock skew gauge
- M2-needsload-test: needs_load push test for the load flow
- M2-e2e: M2 done-when tests (1M load, T-APPLY-3/4, T-ROUTE-2) and hub load config
- M2-sim: real invariants I1/I2/I3/I5/I7 and RunDB simulator

### M3 — Relay, conflicts, admission control and failure handling

- M3-batchcmds: admin batch list/retry/skip, dead-letter model
- M3-purge: janitor partition purge, offline node marking, batch cleanup
- M3-touch: hs_touch and hs_block_lww_delete (migration 00004), touch installer
- M3-lww: LWW apply path with hs_conflict_log
- M3-admission: hub apply worker pool with reserved workers and 429 admission
- M3-relay: hub relay of store->store rows by the applier
- M3-janitorwire: janitor runs in hub and agent; spoke purge keys on peer hub

### M4 — Hardening and release

- M4-docs: runbooks and docs index (planned commands marked)
- M4-verify: admin verify

### Other first-parent commits

- M0 pre-wave: frozen contract, clock Sleeper/Rand, sqlfs, testutil pg helper
- db: roll back on runtime.Goexit, skip tx-closed rollback noise, document no pgx tracing (advisor review of M0-06)
- db: set finished after Commit and Rollback so a panic there still releases the connection (advisor)
- spec amendments A1, A2, S1-S5 (human approved 2026-12-16)
- go mod tidy after M0-03 merge
- go mod tidy after M0-08b/c merges
- docs: decision log
- Dockerfile: build with golang:1.26 to match go.mod (found by M0-09 smoke)
- docs: record F-001 capture overhead finding
- docs: refresh task board (M0 merged, M1 in flight)
- lint: allow G306 in test files (golden file writer)
- test: M1 end-to-end (captured write on spoke reaches hub, both capture modes; concurrent writers; needs_load gating)
- test: poll for the spoke cursor in the M1 e2e test (race found by M1-agentworkers)
- agent: ResponseHeaderTimeout 10m so large batches can land (D-021, deviates from spec text)
- docs: M2 contract draft (wave 1)
- gate: coverage script uses integration tests and pinned toolchain; itest-shared readiness checks TCP
- hub: route registration hooks for pull and load (M2 wave 2)
- docs: D-022 load begin/finish endpoints
- playbook: worker cap 10
- itest-shared: one container per port so parallel workers do not share or remove each other's server
- go mod tidy
- admin: drop duplicate ErrNodeNotFound after ownership/rewind merge
- docs: F-002 hs_txn has no timestamp (lag metric, rewind)
- go mod tidy
- hub: janitor must not register gauges that metrics.HubCollector already exports (hub failed to start); regression test
- docs: D-023 ack failed result for poison hub->spoke batches

## Known limitations

Open items copied from CHANGELOG.md (each needs human sign-off before release):

- D-021: the agent HTTP client's response-header timeout is 10 minutes instead of the spec's 60 s idle read, kept as headroom for large batches queued behind other spokes on a stocktake night (pending human approval).
- D-022: snapshot load adds the additive `POST /v1/load/begin` and `POST /v1/load/finish` endpoints beyond the spec's `GET /v1/load/{table}`, with `load_ttl` (default 30 min) and `max_concurrent_loads` (default 2) (pending human approval).
- D-023: `POST /v1/ack` is specified to accept `result: "failed"` with an optional truncated `error` for poison hub-to-spoke batches so the hub can mark them `failed` and block the channel (pending human approval).
- F-001: row-mode capture overhead measured 1.9x to 2.9x the bare statement on the shared development host, missing the spec's under-15%-extra target on that host (pending human approval).
- F-002: `hs_txn` has no timestamp column, so peer lag and `admin rewind` currently use `hs_batch.created_at` until the proposed `started_at` column is added (pending human approval).
