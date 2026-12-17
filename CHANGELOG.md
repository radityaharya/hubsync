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

Approved deviations, added behaviour and measured limits are recorded in
CHANGELOG.md (the human can reverse the maintainer's
2026-12-16 rulings):

- D-021: the agent HTTP client waits up to 10 minutes for the hub's response
  header instead of the spec's 60 s idle read, kept as headroom for large
  batches queued behind other spokes on a stocktake night (approved modified
  rationale; lower it if M4-bench shows batches never wait beyond ~60 s).
- D-022: snapshot load adds `POST /v1/load/begin` and `POST /v1/load/finish`
  around `GET /v1/load/{table}`, with `load_ttl` (default 30 min) and
  `max_concurrent_loads` (default 2) (approved; part of spec §7).
- D-023: `POST /v1/ack` accepts `result: "failed"` with an optional truncated
  `error` so a poison hub-to-spoke batch can become `failed` and block that
  channel (approved; part of spec §7, §8). Implemented in `internal/hub/pull.go`.
- D-029: `hub.on_row_error` now takes effect: the hub upserts `hs_meta`
  `on_row_error` from its config at start (INFO `hub: on_row_error set` when it
  changes). Spokes keep `block` unless the optional `agent.on_row_error` is set.
- Schema version in `hs_meta` (spec section 10 step 6): `db.Migrate` (so `admin
  migrate up|down`, `hubsync hub` and `hubsync agent` start) now sets
  `hs_meta.schema_version` to the goose version after each `up` or `down`, so
  `/hello` and the console report the real schema; before, only `admin init`
  wrote it and it stayed at the value from init. No new migration. A database
  initialised by an older release is corrected by the first `migrate up` or
  start of the new binary.
- Agent log for an old hub: a new agent whose hello is refused with 400
  `invalid hello body` (a hub from before D-027 rejects the telemetry field) now
  logs `hub rejected hello: ... the hub is probably older than this agent,
  upgrade the hub first (docs/runbooks/upgrade.md)`, at most one WARN per minute
  for that cause; the retry backoff is unchanged. See `docs/runbooks/upgrade.md`.
- D-024: rotated-out node token hashes and expiry live in `hs_meta` key
  `token_prev:<node_id>` because `hs_node` has a single `token_hash` column;
  accepted.
- D-025: `admin rewind --node N` moves the hub's send cursors, and
  `admin rewind --local` moves a spoke's push cursor; both use
  `hs_txn.started_at` (ruling, user can reverse).
- D-028 item 5 (canonical table names, **operators must act on upgrade**): the one
  spelling of a table name in `hs_table`, `hs_outbox`, wire rows, `hs_stage`,
  `sync.yaml` and routes is the unquoted `<schema>.<relname>` (`app.order`,
  `public.Mixed Case`); capture no longer writes the `format('%I.%I')` spelling
  (`app."order"`) that apply rejected as an unregistered table. Migration
  `00006_capture_canonical_table_name.sql` replaces `hs_capture_row` (row mode is
  fixed by migrating). Statement-mode functions embed the name, so run
  `hubsync admin capture install --all` on every node after upgrading
  (idempotent; now prints `rewrote capture: <table>` per table);
  `capture verify` does not compare function bodies. Statement-mode function
  names for tables outside schema `public` are now `hs_cap_<schema>.<table>_<suffix>`.
  `sync.yaml` accepts any catalog spelling (reserved words, mixed case, spaces,
  unicode); a schema or table name containing a dot or a double quote is
  rejected by `admin plan`/`apply`, `capture install` and the generator with an
  error naming the table. Outbox rows already captured under the quoted
  spelling are not rewritten. See `docs/runbooks/schema-migration.md`.
- D-037 items 2 and 3 (capture fidelity and statement-mode limits, migration
  `00007_capture_fidelity.sql`, **operators must act on upgrade**): migration
  adds `hs_fx_key`, `hs_fx_col`, `hs_fx_has`, `hs_fx_sql`, `hs_fx_marker`,
  `hs_fx_merge`, `hs_fx_text` and updates `hs_capture_row` (row mode gets value
  fidelity by migrating). Statement-mode generated SQL now enforces the 1 MiB
  row limit at write time with the same error text as row mode, uses only
  `hs__`-prefixed qualified aliases so no column name can shadow them, and
  writes value fidelity markers; re-run `hubsync admin capture install --all`
  on every node after upgrading (idempotent). The fidelity marker is an extra
  top-level key in `row_data` (spec sections 4, 7, 8): the hub must be upgraded
  before spokes because an old receiver rejects a marker row with
  `schema_mismatch` and holds the batch, while a new hub applies old batches
  unchanged. `admin verify` now folds `hs_fx_text(t)` into checksums so a
  jsonb JSON null vs SQL NULL, float `-0` vs `0` and an XML declaration
  difference are visible. `capture install` now rejects a table name with a
  control character using the same rule and text as `sync.yaml`. Remaining
  limit: `xml[]` drops an XML declaration.
- D-035 (table eligibility warnings): `admin plan` and `admin capture install`
  warn on stderr, one line per finding, never reject: UNLOGGED tables,
  inheritance parents and children, and primary-key columns of type
  `timestamp`/`timestamptz`/`float4`/`float8`/`json`/`money` or a domain over
  them (column and type are named). Exit code stays 0; `--strict` exits 1 on any
  warning (`capture install --strict` stops before installing). Partitioned
  parents, partitions and tables without a primary key are rejected as before.
  `admin plan` has no `--json` output, so no `warnings` array was added. The
  console config page lists the same warnings under checks as warnings (amber,
  not counted in "must fix"); its tables list truncates a long composite key
  inside the cell with the full text in a title tooltip.
- F-001: row-mode capture target is at most 3x the bare single-row insert
  (amended from under 15%); measured 1.9x-2.9x on a shared loaded host and
  2.443x in the M4 full run (`docs/benchmarks/RESULTS.md`). The commit ticket
  ceiling measured 1340.6 commits/s at 8 workers (threshold >500).
- F-002: `hs_txn.started_at` (migration `00005_hs_txn_started_at.sql`) now
  backs exact `hubsync_peer_lag_seconds` and `admin rewind` timing (approved).
- F-003: statement-mode capture target is at most 3x the bare 30,000-row
  UPDATE on a quiet host (amended from under 2x); the M4 full run measured a
  2.953x median on a loaded host (PASS on that host) after M4-stmtfast
  (`n IS DISTINCT FROM o` where the column types support it, `SET jit = off`).
  Statement-mode triggers must be regenerated on existing nodes with
  `hubsync admin capture install`.
- M4 full benchmarks (`docs/benchmarks/RESULTS.md`) were run on a shared,
  loaded host: hub apply measured 8554.1 rows/s at 100 spokes (MISS against
  the 10,000 rows/s target); re-measure on target hardware.
- TLS (`docs/runbooks/tls.md`, `test/tlscheck`): the hub reloads
  `hub.tls_cert_file`/`hub.tls_key_file` and the agent reloads
  `agent.tls_ca_file` on `SIGHUP` (D-037 item 5); neither exits on `SIGHUP`, a
  bad new pair or CA file is refused with an ERROR log and the old one keeps
  serving, established connections are not dropped, `deploy/systemd` units have
  `ExecReload=/bin/kill -HUP $MAINPID`. Replacing a file without `SIGHUP`
  changes nothing. `hubsync doctor`'s `fix:` lines still say
  "restart"; a `SIGHUP` reload is equivalent. If the hub's `tls_cert_file` holds only the leaf
  of an intermediate-signed certificate, agents fail with `x509: certificate
  signed by unknown authority`. `hubsync doctor` gained `tls_keypair`,
  `tls_expiry` (warn under 14 days), `tls_san`, `tls_chain`, `tls_key_mode`
  (hub) and `tls_ca_file`, `hub_url_scheme` (agent). The agent HTTP client now
  refuses a redirect from `https://` to `http://` (found by `test/tlscheck`: Go
  resent the request with the bearer token in plaintext). Known weak message,
  not fixed: an agent configured with `insecure_plaintext` and an `http://` URL
  against the TLS port reports a bare `unavailable` (`internal/wire`).
- Security/operations limits (`docs/security.md`): mTLS is optional and not
  configured by Hubsync itself; tokens have no expiry and rotate only via
  `admin node token rotate`; there is no scheduled automatic rotation and no
  node disable/delete command in v1; expired `token_prev` entries are cleaned
  lazily on the next rotation; the hub admin listener uses plaintext HTTP and
  must stay on loopback or a private interface.
- Console (`docs/security.md`, `docs/runbooks/console.md`): agent-side
  `push_mean_ms`/`pull_mean_ms`/`apply_mean_ms`, `retry_rate`, `paced_seconds`
  and the hub-measured `clock_offset_ms` are shown when fresh telemetry reports
  them (per-table capture/batching latency, compression ratio, standby lag and
  hub disk remain `null`/"not collected"); in-memory chart history restarts
  with the hub; the web UI is embedded only when `web/` is built with `make
  web`.
- D-037 items 4 and telemetry (`docs/runbooks/console.md`): a spoke whose push
  the hub rejects (`apply_failed`, `too_large`, `bad_batch`) is `failing` in
  the console and `hubsync status` with the sanitised hub error text
  (`hs_meta` key `push_error:<node>`, cleared by the next successful push;
  Errors page group `push_rejected`). Fresh `paced_seconds > 0` classifies a
  spoke `paced` ("paced by hub, Ns busy in the last 5m") and lists it under the
  `behind` filter; the console clock offset turns amber above 2 s.
- Unrouted tables (D-037.1, `hubsync_rows_skipped_total`): the hub applies and
  relays a pushed row only when an enabled route sends its table from the
  pushing node's group to `hub`; other rows are skipped (counted, WARN once per
  node and table per 10 minutes) and the batch is still acknowledged. The agent
  also stops pushing such rows once it has a config. Rows captured before a
  route existed are skipped for good: run `hubsync admin backfill --table T`
  after adding the route. A deployment that relied on pushing an unrouted table
  must add its `store->hub` route before upgrading the hub.
