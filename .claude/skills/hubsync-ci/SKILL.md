---
name: hubsync-ci
description: Use when pushing a Hubsync branch, opening or merging a PR, reading CI results, or reporting that something passed. Covers what CI runs, how to read failures, the fast-forward merge method for the protected main branch, and the rule about only claiming what was seen.
---

# Hubsync CI and merging

## What runs

`.github/workflows/ci.yml`, orchestrated:

1. **Plan** decides if the heavy stages run. A PR that only changes `docs/`, `*.md` or LICENSE skips them.
2. **Lint and unit**, **Coverage gate** (85% on outbox, apply, wire, route, capture).
3. **Integration**: PG 14, 16, 18 x groups `core`, `apply-sim`, `e2e`, `cluster` (12 jobs).
4. **Image**, then **Image and smoke**; **Short Postgres simulation** (3 seeds, `make sim-db` against a PostgreSQL 18 service; `make sim` is the in-memory skeleton).
5. **CI result** is the one required check on `main`. It passes when every stage passed or was skipped by the plan.

Other workflows: `bench.yml` (performance guardrails, see `hubsync-perf`), `nightly.yml`, `soak.yml`, `release.yml`.

Every push to a PR branch starts two runs: a push run (lint, unit, coverage) and a PR run (everything). A newer push cancels the older PR run. Expect 24 passes and 4 skips on a full run.

## Checking a PR

```bash
gh pr checks <n>                                  # one line per job
gh pr checks <n> | awk -F'\t' '{print $2}' | sort | uniq -c    # pass/pending/fail counts
gh run view <run-id> --log-failed | tail -200     # failure output
```

If the session has T3 Code PR tools, use them instead: `pull_request_create`, `watch_pull_request`, `ci_logs` (cap `tailLines` at 2000), `ci_rerun`. Watch a PR when waiting on its checks, then end the turn; do not sleep-poll. Unwatch before handing back.

## Reading a failure

- Find the first failing test, not the last line. Integration output is long; use the failing job's log and look for `--- FAIL`.
- Look at which PG versions failed. Failing on one version only points at version-specific SQL or timing; failing on all points at the code.
- Do not rerun to "see if it goes away" without writing down what failed. A pass after a rerun is not a fix. See `hubsync-flaky-test`.
- `Package timings` and the uploaded `itest-pg*` artifacts hold the full test output.

## Only claim what you saw

Say "all 24 checks passed" only after reading the check list. If a job is pending, skipped or was never run, say so. If you could not run something (soak, managed Postgres, real hardware), say that plainly instead of implying it passed.

## Merging (main is protected)

The `pull_request_merge` tool on this setup cannot fast-forward, and merge commits are not wanted: history is linear. When every check is green:

```bash
git fetch origin
git merge-base --is-ancestor origin/main origin/<branch> && echo ff-ok   # must print ff-ok
git push origin <branch-head-sha>:refs/heads/main                         # plain push, no --force
gh pr view <n> --json state -q .state                                     # MERGED
```

If it is not a fast-forward, rebase the branch onto `origin/main`, push, and wait for CI again. Never force-push `main`. Branch protection requires the `CI result` check but does not enforce for admins, so the push works for the owner's account only after checks are green; do not use that to skip red checks.

After merge: delete your own branch and worktree (`git push origin --delete <branch>`, `git worktree remove <dir>`). Never delete `hs-*` branches without being told to.

## PR hygiene

- One concern per PR. Title says what changed; body says what changed and how it was verified, with the evidence (check counts, measured numbers).
- Update `docs/spec.md` and `CHANGELOG.md` in the same PR when behavior changes. `make docs-check` is cheap and runs locally.
- Run `go run github.com/rhysd/actionlint/cmd/actionlint@latest .github/workflows/*.yml` after editing a workflow.
