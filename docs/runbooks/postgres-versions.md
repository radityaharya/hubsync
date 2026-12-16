# PostgreSQL versions

## Purpose

Record which PostgreSQL major versions the SQL-heavy integration suites were
run against, what passed or failed, and what that evidence says about the
minimum supported version. The spec supports PostgreSQL 14 or newer and its
CI matrix names 14, 16 and 18 (spec sections 1 and 12); this runbook keeps the
measured results of running the same suites locally against other majors.

The repository default image is `postgres:18-alpine`: `scripts/itest-shared.sh`
reads `HS_PG_VERSION` (default `18`) and `HS_PG_PORT` (default `55442`), and
the integration workflow in `.github/workflows/ci.yml` sets `HS_PG_VERSION`
from the matrix `["14", "16", "18"]` for `make itest`.

## Run

Run one version at a time, each on its own port, with the shared container:

```sh
HS_PG_VERSION=14 HS_PG_PORT=56421 make itest-shared \
  PKG='./internal/outbox/... ./internal/capture/... ./internal/apply/... ./internal/route/... ./internal/db/... ./internal/admin/... ./internal/janitor/...'
```

`make itest-versions VERSIONS="14 16 17" PKG='...'` loops the same command
over the listed majors, starting at `HS_PG_PORT` (default 56421) and using
one port per version. The container is removed after each run unless
`KEEP=1` is set. `itest-shared.sh` uses a tmpfs data directory sized 2 GB
(`/var/lib/postgresql/data` before PostgreSQL 18, `/var/lib/postgresql` from
18 on) and the test-speed settings `fsync=off`, `synchronous_commit=off`,
`full_page_writes=off`, `max_connections=500`, `shared_buffers=256MB`.

## Results

Run date: 2026-12-17 (UTC log timestamps 2026-12-16 19:17 to 19:34). Each run
used the package list in the `Run` section, in a fresh worktree of branch
this branch (from `m0`), with `golangci-lint`/`go vet` unaffected
(no Go changes). Logs: `/tmp/hubsync/pgv-<version>.log` on the machine that
ran the sweep.

| Version | Image tag (image id) | `SELECT version()` | Packages run | Result | Failures and classification | Date |
| --- | --- | --- | --- | --- | --- | --- |
| 14 | `postgres:14-alpine` (`sha256:f9ced5a992d84a7585a00c34746fc25b02c39652744bcaa4e8a3ae9744342029`) | `PostgreSQL 14.25 on x86_64-pc-linux-musl, compiled by gcc (Alpine 15.2.0) 15.2.0, 64-bit` | outbox, capture, apply, route, db, admin, janitor | FAIL (2 packages) | `internal/apply`: `TestAdvGeneratedColumns/fast` and `/sequential` — test assumption (PG 18 syntax). `internal/admin`: `TestDX2_Discover_StatementCandidateFromStats_Integration` — test assumption (missing PG 15 function). Details below. | 2026-12-17 |
| 16 | `postgres:16-alpine` (`sha256:f67ed0fd71923a18e1e67a6a1a3592056b3b85616fdff9c8dc17ef2ea0ebc729`) | `PostgreSQL 16.16 on x86_64-pc-linux-musl, compiled by gcc (Alpine 15.2.0) 15.2.0, 64-bit` | outbox, capture, apply, route, db, admin, janitor | FAIL (1 package) | `internal/apply`: `TestAdvGeneratedColumns/fast` and `/sequential` — test assumption (PG 18 syntax). | 2026-12-17 |
| 17 | `postgres:17-alpine` (`sha256:79bd7c99e923138f136f8009d6bffa66e21e9d4fda5c0c561b00fc9c90cfe537`) | `PostgreSQL 17.11 on x86_64-pc-linux-musl, compiled by gcc (Alpine 15.2.0) 15.2.0, 64-bit` | outbox, capture, apply, route, db, admin, janitor | FAIL (1 package) | `internal/apply`: `TestAdvGeneratedColumns/fast` and `/sequential` — test assumption (PG 18 syntax). | 2026-12-17 |

Per-package output (`ok` or failure):

| Version | outbox | capture | apply | route | db | admin | janitor |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 14 | ok 35.988s | ok 21.073s | FAIL 277.632s | ok 12.352s | ok 14.214s | FAIL 73.385s | ok 40.662s |
| 16 | ok 33.372s | ok 16.926s | FAIL 298.312s | ok 9.461s | ok 17.472s | ok 72.322s | ok 37.893s |
| 17 | ok 33.766s | ok 18.945s | FAIL 289.655s | ok 9.917s | ok 20.658s | ok 71.234s | ok 37.961s |

### Not run

- PostgreSQL majors 15, 18 and older majors (13 and below): not run for this
  sweep. 18 is the repository default and is covered by CI; 15 is between the
  tested 14 and 16.
- Packages outside the list above: not run per version. That includes
  `internal/wire`, `internal/hub`, `internal/load`, `internal/verify` and
  `internal/config` (unit tests still run with `make test`), and the
  process-level suites `test/ha`, `test/upgrade`, `test/restore`,
  `test/smoke`; `make sim-db`, `make bench` and `make soak` were not run.
- Version-specific behaviour of the Compose stack
  (`deploy/docker-compose.yml` pins `postgres:18` for hub and store1 and
  `postgres:16` for store2) was not re-run.

### Failures

1. `TestAdvGeneratedColumns` (`internal/apply/shapes_adv_test.go:644`), with
   subtests `fast` and `sequential`. Exact error on all three versions (14,
   16, 17):

   ```
   exec "CREATE TABLE app.gen (id int PRIMARY KEY, a int NOT NULL DEFAULT 1,
   				g int GENERATED ALWAYS AS (a * 2) STORED, v int GENERATED ALWAYS AS (a * 3) VIRTUAL)": ERROR: syntax error at or near "VIRTUAL" (SQLSTATE 42601)
   ```

   Classification: **(c) test assumption**. `GENERATED ALWAYS AS (...) VIRTUAL`
   and stored-plus-virtual generated columns are PostgreSQL 18 syntax; the test
   unconditionally creates a virtual generated column, so it cannot run on
   majors before 18. The product apply paths did not fail; the table setup
   did. Not fixed here (outside scope). A regression test can guard the
   virtual column test by server major (for example via `PGVersion` in
   `internal/testutil`).

2. `TestDX2_Discover_StatementCandidateFromStats_Integration`
   (`internal/admin/discover_integration_test.go:142`), PostgreSQL 14 only.
   Exact error lines:

   ```
   discover_integration_test.go:142: pg_stat_force_next_flush: ERROR: function pg_stat_force_next_flush() does not exist (SQLSTATE 42883)
   discover_integration_test.go:154: busy writes/day = 0, want statement candidate with threshold 5000
   ```

   Classification: **(c) test assumption**. `pg_stat_force_next_flush()` was
   added in PostgreSQL 15; on 14 the test logs the missing function and then
   reads `pg_stat_*` counters before the lazy flush has made the writes
   visible, so `WritesPerDay` stays 0. The test passes on 16 and 17. Product
   `admin.Discover` did not error. Not fixed here (outside scope).

No failure was classified as environment (port, tmpfs, timeout under load)
or as a product SQL incompatibility; no package needed a rerun alone.

## Minimum version supported by this evidence

The SQL-heavy suites exercise the product's SQL on PostgreSQL 14 with no
product-SQL failure: outbox, capture, route, db and janitor are green on 14,
and the only 14 failures are the two test-side assumptions above. The
evidence therefore supports PostgreSQL 14 as the minimum version once those
two tests are guarded by server major, matching the spec's "PostgreSQL 14 or
newer". As the tree stands today the suites are red below PostgreSQL 18 solely
because of `TestAdvGeneratedColumns`; a fully green pre-18 suite requires that
guard (and a PG 14 guard or fallback for `pg_stat_force_next_flush`).
