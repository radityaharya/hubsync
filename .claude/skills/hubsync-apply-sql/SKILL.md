---
name: hubsync-apply-sql
description: Use when changing how Hubsync applies, stages, collapses, relays or captures rows, or any SQL in internal/apply, internal/capture, sql/ or migrations/. Lists where each rule lives, the equivalence tests to extend, and the traps found so far (key text vs value, locking, quoting, capture cost).
---

# Changing apply and capture SQL

## Map

Receiving side, `internal/apply`:

| Concern | Where |
| --- | --- |
| Entry, staging (`COPY` into temp `hs_stage`), transaction setup | `apply.go`, `sql/apply_tx_setup.sql`, `sql/db_hs_stage.sql` |
| Fast path (set based, collapse last change per key) | `fastpath.go` (`buildFastUpsertSQL`, `buildFastDeleteSQL`) |
| Sequential path (reference semantics, row by row) | `apply.go` (`applySequentialWithTally`, `upsertSQL`, `deleteSQL`) |
| Last-write-wins | `lww.go` (`lwwWinnerOrder`, upsert, conflict log) |
| Relay (hub copies rows for other stores) | `relay.go`, `sql/apply_relay_insert.sql` |
| Dead letters (bisection of a bad transaction) | `deadletter.go`, `sql/apply_deadletter_*.sql` |
| Value fidelity (`to_jsonb` is not exact for some types) | `fidelity.go` |

Per-table statements are Go strings built from `tableMeta`; fixed ones are `sql/*.sql`. A rule such as "group staged rows by primary key" appears in several of them (`DISTINCT ON (pk)` in fastpath.go, lww.go twice, relay.go, `apply_relay_insert.sql`, and `DISTINCT pk` in the fast delete). Grep for the shape, not for one file: `rg 'DISTINCT ON|DISTINCT pk|ORDER BY pk' internal sql`.

## Rules

1. **Sequential is the reference.** The fast path, the LWW fast path and relay must leave the same rows as sequential. Every apply test runs both through `advPaths`. A new case goes in `shapes_adv_test.go` (or `apply_adv_test.go`) with a loop over `advPaths`, plus a model or digest comparison where the shape is random (`fastpath_integration_test.go`, `internal/sim`).
2. **Reproduce first, with a test that fails on current code.** Check it fails (locally if cheap, otherwise by pushing the test alone and reading CI), then fix. Several skipped `TestAdvKnown_*` tests are ready-made reproductions: unskip, fix, keep.
3. **Keys are compared by value, not by text.** `hs_stage.pk` is `jsonb`. Two spellings of one key (a `timestamptz` rendered with different offsets, floats, `money`) are different jsonb. Any grouping, `DISTINCT`, join or delete that uses `pk` as a whole compares text. Decode through `jsonb_populate_record(NULL::<table>, pk)` and compare the typed columns. `admin plan` already warns about such primary keys (`pk_type_not_canonical`, D-035) but warns only; apply must still be correct.
4. **Lock what you read to decide.** The LWW conflict log reads local rows `FOR UPDATE` so two batches for one key cannot both log "incoming won". If a decision and a write must agree, they need one lock or one statement.
5. **Quote identifiers** with `pgx.Identifier{...}.Sanitize()`; there is a test that every builder quotes every identifier (`TestAdvSQLBuilders_QuoteEveryIdentifier`). Add new builders to it. Names with spaces, quotes, reserved words and unicode are normal here.
6. **Fidelity.** Use `fidelityColExpr` / `fidelityLWWColExpr` for column values; do not write `r.col` directly.
7. **Deferred constraints and savepoints.** The apply transaction runs `SET CONSTRAINTS ALL DEFERRED` and a savepoint around the fast path; a fast-path unique or exclusion conflict (`23505`, `23P01`) rolls back to the savepoint and replays sequentially. A new statement must keep that working.
8. **Capture runs inside user transactions.** `hs_applying()` (migration 00011) is called per captured row; measure before adding work there (see `hubsync-perf`).
9. **Migrations** are forward-only and numbered. Anything that changes an installed function must be safe to re-run and safe with the role model (`SECURITY DEFINER` only where needed, and say why).

## Plans, stats and cost

Do not guess. When a statement's speed matters, get `EXPLAIN (ANALYZE, BUFFERS)` from a CI run or a throwaway Postgres rather than reasoning from the SQL text; `hs_stage` is a temp table, so statistics exist only after the `ANALYZE` that runs above `analyzeThreshold`.

## Before saying it is done

- The reproduction passes on both paths, on PG 14, 16 and 18 (CI matrix; the SQL differs between versions in subtle ways).
- `go vet -tags 'integration bench' ./...` is clean.
- `docs/spec.md` section 8 (and 4 for capture) still describes what the code does; D-numbers cited in comments still make sense.
- If a deferred item became fixed, update `docs/runbooks/limits.md` and `docs/spec.md` section 15.
