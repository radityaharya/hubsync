---
name: hubsync-flaky-test
description: Use when a Hubsync test failed once in CI and passed on rerun, failed on only one Postgres version, or is described as flaky. Gives the order of work (record, reproduce, find the cause, fix, prove) and the causes that have already turned out to be real in this repo.
---

# A test failed once

A single red run is a finding. Past failures here turned out to be real product bugs, test races and environment collisions, and rerunning would have hidden all three.

## Order of work

1. **Record it before rerunning.** Job name, PG version, test name, the first failure line, seed if there is one. Keep the log (`ci_logs` or `gh run view --log-failed`).
2. **Decide the class.**
   - *Product bug*: the invariant that failed is a real promise (for example `I1_spoke_rows_on_hub`, a conflict log entry). Treat as a bug.
   - *Test race*: the test reads state before the system has finished (a hub cursor read before the ack arrived).
   - *Environment*: a port, a temp path, a shared database, noisy runner timing.
3. **Reproduce on purpose.** Loop the test in CI rather than on a laptop: a throwaway workflow (or `workflow_dispatch` run) with `-count=N`, `-race`, the same `ITEST_GROUP` and PG version. A reproduction that fails 4 of 5 times is what turns a theory into a finding. Seeded simulations: rerun the failing seed alone, many times.
4. **Find the cause, then fix the cause.** Do not add sleeps, retries or longer timeouts unless the wait is itself the correct behavior (then wait on the condition, with a deadline, not for a fixed time).
5. **Prove it.** The same loop passes where it failed before. For a product bug, add a test that fails on the old code and keep it.
6. **Write it down** in the commit message: what failed, which class, what you changed, how it was proven.

## Causes already found in this repo

| Symptom | Real cause | Fix |
| --- | --- | --- |
| Conflict log recorded two "winners" for one key under concurrent pushes | The conflict query read local rows without a lock, so both batches saw the same old row | `FOR UPDATE OF t` in the conflict CTE (`internal/apply/lww.go`) and `lww_concurrent_integration_test.go` |
| Pull test sees an old hub cursor | The spoke commits its apply before it acks, so the hub cursor moves later | Wait up to 30 s for the cursor to reach the value (`TestTROUTE2_HubToStoreEndToEnd`) |
| Chaos `converge` passes but `assertNothingStuck` sees a hub unacked batch | The spoke commits its apply before its ack POST is processed by the hub, so hub->store `hs_batch` is still `sent` when spoke rows match | `converge` waits for that spoke's hub outbox to drain (`hubDrained` in `test/chaos/rig_integration_test.go`) |
| HA tests "address already in use" | Default port base 55932 sat in the Linux ephemeral range and collided with outbound or TIME_WAIT sockets | Port base 29930, below 32768 (`test/ha`) |
| Capture overhead guardrail flapped | Single-shot ratio on a noisy runner | Median of 5 alternating rounds, limit 3.75x (see `hubsync-perf`) |
| PG 14 `TestSimDB_Seeds1To5Green` seed 4, `I1_spoke_rows_on_hub` | Seen once, never reproduced. It may be the conflict-log race above. Not confirmed | Open. Loop seed 4 on PG 14 in CI before closing it |

## Things to check first

- Is the test using `testutil.NewMigratedDB` (a database per test) or sharing state?
- Does it bind a fixed port? Use port 0 or a base below 32768.
- Does it assume ordering the product does not promise (`ORDER BY` missing, goroutines)?
- Does it compare timestamps or elapsed time on a shared runner?
- Is the failure only on one PG version? Check that version's behavior of the SQL before blaming timing.
