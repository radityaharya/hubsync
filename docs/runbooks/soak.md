# Soak

## Purpose

Run the release soak driver from spec sections 12 and 13: a long real-time run
with 20 simulated spokes, steady seeded trading/catalog/shared-edit workload,
nightly stocktake bursts on a rotating subset of spokes, and random injected
faults. After every epoch the driver quiesces and checks invariants I1 through
I8. The first violation stops the run and prints the seed, epoch and invariant
(counts only, never row data) so the run can be replayed.

The driver lives in `internal/sim/soak.go`; it reuses the same workload and
fault machinery as the real-Postgres simulator (`make sim-db`) on one
long-lived environment. It creates its own hub and spoke databases on the
server named by `HS_PG_DSN` once at the start and drops them at the end; it
does not reprovision between epochs.

## Preconditions

- A disposable PostgreSQL server is reachable, for example the shared test
  container. `scripts/itest-shared.sh` uses test-only `fsync=off` settings;
  never point a production server at it.

  ```sh
  export HS_PG_PORT=55981
  scripts/itest-shared.sh up          # prints the server DSN
  export HS_PG_DSN="postgres://postgres:postgres@127.0.0.1:${HS_PG_PORT}/postgres?sslmode=disable"
  ```

  Or pass `DSN=postgres://...` on the `make soak` command line. Every soak
  creates one hub database plus one database per spoke (`hs_sim_*`) and drops
  them on exit, including on failure.

- Go toolchain matches `go.mod`; no other service or Docker Compose stack is
  needed (the soak driver runs hub and agents in-process against the Postgres
  server, like `make sim-db`).

- For the real release gate, budget 72 hours of wall clock plus the final
  cleanup. The soak cannot be shortened to satisfy the gate.

## Run

Release soak:

```sh
make soak HOURS=72
```

Flags forwarded to the driver (`go run ./internal/sim/cmd/sim -soak ...`):

| Flag | Default | Meaning |
| --- | --- | --- |
| `-hours N` | `72` | Real hours to run; fractional values work, e.g. `-hours 0.25`. |
| `-duration D` | unset | Real duration override (e.g. `-duration 15m`); takes precedence over `-hours`. |
| `-spokes N` | `20` | Simulated spokes. |
| `-seed S` | `1` | Deterministic seed for workload, nights, faults and DB key bands. |
| `-night-interval D` | `24h` | Real-time interval between stocktake nights. |
| `-epoch D` | `1h` | Real-time length of one RunDB-style epoch. |
| `-fault-interval D` | `15m` | Maximum real-time gap between faults; each gap is random in `[D/2, D]`. |
| `-ops N` | `max(20, 2*spokes)` | Generated workload operations per epoch. |
| `-min-fired R` | `0.75` | Minimum fired/planned fault ratio for the end-of-run `F0_fault_coverage` check. |
| `-dsn URL` | `$HS_PG_DSN` | Postgres server DSN. |

Make variables map directly: `SPOKES`, `SEED`, `NIGHT_INTERVAL`, `EPOCH`,
`FAULT_INTERVAL`, `OPS`, `MIN_FIRED`, `DSN`.

Short verification run (about 15 minutes real time; use for smoke-checking the
driver before a release window):

```sh
make soak HOURS=0.25 SPOKES=8 NIGHT_INTERVAL=3m EPOCH=60s
```

The integration test runs a ~3 minute version (4 spokes, 20 s epochs, 45 s
nights, 15 s fault interval) and asserts at least 4 epochs, at least one
stocktake burst, at least 6 distinct fired fault kinds and no violations:

```sh
HS_PG_PORT=55982 make itest-shared PKG='./internal/sim/...'
```

Nightly CI runs `make sim-db SEEDS=20 SPOKES=6` against a PostgreSQL service
container (see `.github/workflows/nightly.yml`); the manual 72-hour soak
workflow is `.github/workflows/soak.yml`.

## What it checks

### Workload and schedule

- Each epoch generates a seeded workload with the same generators as RunDB:
  sales on spokes, catalog product and price changes on the hub, shared
  customer edits (including LWW updates/deletes from spokes), and per-epoch
  disjoint primary-key bands so the same environment can be reused.
- Every `NightInterval`, a stocktake burst runs on a rotating subset of spokes:
  `max(2, ceil(spokes/4))` spokes per night (5 of 20), rotating through the
  spoke list. Each burst inserts `HS_SIM_STOCKTAKE_LINES` count lines in
  statement-mode chunks (default 5000; set the env var lower for tests) and
  posts the header plus adjustments in one transaction.
- Faults are drawn from a shuffled bag of all eight existing fault kinds
  (`drop_response`, `duplicate_request`, `cut_response`, `kill_restart`,
  `partition`, `restart_hub`, `hold_tx`, `abort_after_capture`) at random
  intervals no longer than `FaultInterval`.

### Per-epoch accounting and invariants

After each epoch the driver:

1. waits for quiescence (bounded by `QuiesceTimeout`, default 60 s; a timeout
   is an `I5_no_stuck_batch` violation), and records the quiesce time. The
   soak checks the I5 conditions on every spoke before the hub, so a hub apply
   that commits while the check runs cannot leave the system looking settled
   early;
2. checks all eight invariants from `internal/sim/invariants.go`:
   `I1_spoke_rows_on_hub`, `I2_hub_rows_on_spokes`, `I3_shared_tables_identical`,
   `I4_commit_order_whole_txn`, `I5_no_stuck_batch`,
   `I6_conflict_log_explains_lww`, `I7_old_partitions_droppable`,
   `I8_lww_convergence`;
3. records process RSS and goroutine count.

It writes one progress line per epoch:

```
soak epoch=3 elapsed=3m0s ops=40 faults=4/4 violations=0
```

Fields are the 1-based epoch number, real elapsed time from soak start, ops
executed in the epoch, faults fired/planned in the epoch, and violations
counted in the epoch. At the end the driver also checks `F0_fault_coverage`
against `MinFiredRatio` over all planned faults and prints a final line:

```
soak result seed=1 elapsed=15m0s epochs=15 ops=285 faults=1/1 missed=[] violations=0
```

`make soak` exits non-zero on any violation, driver error or context
cancellation.

The soak records per-epoch stats (ops, faults fired/planned, quiesce time,
invariants checked, violations, stocktakes, RSS, goroutines) and the CLI
returns exit code 1 on a violation or error, 2 on invalid flags.

### Fail fast and replay

The first violation stops the soak immediately. Output names the seed, epoch
and invariant, with counts only and no row contents, for example:

```
FAIL seed=7 epoch=2 invariant=I1_spoke_rows_on_hub: ...
```

Replay with the same seed and schedule, adding `SEED=` and the same timing
flags. For an integration-test reproduction, use a short configuration with
the same seed:

```sh
make soak SEED=7 HOURS=0.25 SPOKES=8 NIGHT_INTERVAL=3m EPOCH=60s
```

The deterministic seed fixes the world topology, workload, night rotation and
fault schedule. Wall-clock scheduling and fault timing still depend on real
load, so verify a failure under the same settings and capture the printed
output.

### Memory and goroutine guard

- **Stated bound:** away from its first-epoch baseline, the process may not
  hold more than 256 additional goroutines while growing monotonically.
  Concretely, the guard fails with invariant `M1_goroutine_growth` when
  `goroutines > baseline + 256` and the goroutine count strictly increased on
  at least two consecutive epoch steps (`baseline` is the first epoch's count).
  Jitter or a single spike inside the bound does not fail the run.
- Same-process memory is expected to stay bounded: the driver waits for
  epoch work, held transactions, stocktake goroutines and the async wait group
  before moving on, and agent/hub goroutines are reused across epochs.
- RSS (process resident set size from `/proc/self/statm`) and goroutine count
  are recorded per epoch in `SoakEpoch` for diagnosis; RSS is not a pass/fail
  threshold, only the goroutine bound above gates the run.

## Expected resource use

- One PostgreSQL server with `1 + spokes` temporary databases (21 for the
  release run) and, per epoch, concurrent hub/agent connections from 20
  in-process spokes. The shared test Postgres container is configured for
  `max_connections=500`.
- One Go process hosting the in-process hub and all simulated agents plus the
  load generator; expect a few hundred goroutines and modest RSS on a dev
  laptop, recorded per epoch.
- Stocktake lines default to 5000 per burst in the simulator helper (set
  `HS_SIM_STOCKTAKE_LINES` for a smaller test); each night rotates 5 of 20
  spokes. The release soak intentionally runs for 72 hours of real time and
  is not run by pull-request CI.
- Disk holds the temporary databases and their WAL for the life of the run;
  cleanup drops them with `WITH (FORCE)`. Plan free space for the workload
  volume and keep the server otherwise idle.

## Known limits

- The soak drives the in-process hub and agents over localhost against a
  Postgres server; the Docker Compose binary stack and network faults remain
  covered by `make smoke` and the fault transport in `internal/sim`.
- A short soak verifies the driver, schedule and invariants, not the 72-hour
  release gate itself; record the real 72-hour run output with the release.
- The simulator reports the invariant set implemented in
  `internal/sim/invariants.go`; faults other than the eight listed above are
  not injected by the soak schedule.
