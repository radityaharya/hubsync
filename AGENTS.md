# Hubsync: working agreement for coding agents

Hubsync syncs PostgreSQL between a hub and many spokes (stores) with an outbox, batches, cursors and a commit ticket. Go, PostgreSQL 14 to 18, one binary. The contract is `docs/spec.md` (as built, not a to-do list); the code wins if they disagree, and then the spec gets fixed.

## How we work

- **Default branch is `main`**, protected: it needs the `CI result` check. Work on a branch, open a PR, let CI run, merge when green.
- **Verify on GitHub Actions.** The repo is public, so runners are free. Anything heavy (the Postgres 14/16/18 integration matrix, simulations, benchmarks, soak, image build) runs in CI, not on a laptop. Cheap checks are fine locally: `go build`, `go vet`, `go test` on a package without the `integration` tag, `golangci-lint`, `actionlint`, `make docs-check`.
- **Local heavy runs are allowed when the owner says so** (they sometimes work on a more powerful laptop). If they say "run it here", do. Otherwise default to CI.
- **Never run anything on the owner's servers** (for example `tencent-01`), not even for a quick test. If a check needs more than GitHub offers, ask.
- **Never delete `hs-*` branches or worktrees** without explicit permission. They hold earlier milestone work. Branches you created yourself are yours to clean up after merge.
- **Only claim what you saw.** "Passed" means you ran it, or read the CI result, and saw it pass. "Not run" and "not verified" are fine answers; say which environments were never exercised.
- **Benchmarks run in GitHub Actions only** (shared laptops are too noisy for the guardrails). See the `hubsync-perf` skill.
- Keep the spec honest: when behavior changes, update `docs/spec.md` in the same PR. Section numbers stay stable because code comments cite them (for example "spec section 8").

## Layout

| Path | What |
| --- | --- |
| `cmd/hubsync` | CLI: `hub`, `agent`, `admin`, `capture`, `doctor`, `init`... |
| `internal/capture` | Triggers and the commit ticket on each node |
| `internal/outbox`, `internal/wire` | Outbox rows, batch encoding, error kinds |
| `internal/apply` | Receiving side: stage, fast path, sequential path, LWW, relay, dead letters |
| `internal/route`, `internal/agent`, `internal/hub` | Routing, spoke agent, hub server |
| `internal/sim` | Deterministic simulation and the soak driver |
| `internal/admin`, `internal/verify` | Plan/apply of `sync.yaml`, drift checks |
| `sql/*.sql` | Embedded SQL, loaded with `sqlfs.Must("name.sql")` |
| `migrations/` | Numbered schema migrations (`00013_...sql`) |
| `test/` | Cross-package suites, among them `bench`, `chaos`, `ha`, `restore`, `smoke`, `security`, `tlscheck`, `upgrade` |
| `docs/` | `spec.md`, runbooks, design notes (proposals), generated CLI reference |

## Rules that are easy to get wrong

- **SQL lives in two places.** Fixed statements are in `sql/*.sql`. Per-table statements are built as Go strings (`internal/apply/fastpath.go`, `lww.go`, `relay.go`, `apply.go`). A change to one rule (for example how staged rows are grouped per key) usually touches both. Search `sql/` and the Go builders before you call a change complete.
- **Quote identifiers** with `pgx.Identifier{...}.Sanitize()` or `%I`; table names are `schema.table` unquoted in storage (spec section 3, canonical spelling).
- **The sequential apply path is the reference semantics.** The fast path must give the same result. Apply tests run both (`advPaths` in `internal/apply/shapes_adv_test.go`).
- **A new migration** takes the next number in `migrations/`. Docs that claim a "current" schema version must be updated, or `make docs-check` fails (`scripts/docs-freshness-check.sh`). Functions that run inside capture triggers must stay cheap; see `hs_applying` (migration 00011) for how that was measured.
- **Generated docs**: `docs/cli.md` comes from `scripts/gen-cli-docs.sh`. If you change CLI flags, regenerate it or `make docs-check` fails.
- **Lint** is `govet`, `staticcheck`, `errcheck`, `gosec` (see `.golangci.yml`). Integration tests use build tag `integration`; benchmarks use `bench`.
- **Comments**: match the density of the file you are in. Explain why, not what.

## Tests

- Unit: `go test ./path/...` (no database).
- Integration: build tag `integration`, needs Postgres through `HS_PG_DSN` (`testutil.NewMigratedDB` creates a migrated database per test). CI splits them by `ITEST_GROUP` = `core`, `apply-sim`, `e2e`, `cluster` across PG 14, 16 and 18. Locally, `make itest-shared PKG=./internal/apply/...` starts one throwaway Postgres container.
- A test that fails once in CI is a finding, not noise. See the `hubsync-flaky-test` skill.

## Working with CI

- Each push to a PR branch starts two runs: a push run (lint, unit, coverage only) and a PR run (everything). Docs-only PRs skip the heavy jobs through the `Plan` job.
- Look at results with `gh pr checks <n>` and `gh run view <id> --log-failed`. See the `hubsync-ci` skill for merging and for the fast-forward method this repo uses.

## Known open items (do not "fix" silently)

Tracked in `docs/spec.md` sections 13 and 15 and `docs/runbooks/limits.md`: the 72-hour soak has never run (GitHub jobs stop at 6 hours); managed Postgres (RDS, Cloud SQL, Azure) is unverified; hub apply measured 8,554 rows/s against a 10,000 target in the full 13-million-row run (not repeated since the 429 fix; the small CI run reads 22k to 59k rows/s); the failed-auth limiter runs after the token lookup; some design notes in `docs/design/` are proposals only.

## Skills in `.claude/skills/`

`hubsync-ci` (verify, read logs, merge), `hubsync-apply-sql` (change apply or capture SQL safely), `hubsync-perf` (benchmarks and the regression gate), `hubsync-flaky-test` (diagnose a test that failed once).
