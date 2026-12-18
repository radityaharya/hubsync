# PostgreSQL settings tuning for hub apply (M4)

**All numbers here were measured on a shared, heavily loaded KVM host, not
target hardware, and are indicative only.** Load average on this 12-CPU guest
ranged from roughly 10 to above 200 during the day's runs because other parallel
work ran concurrently. An identical baseline measurement varied by 1.87x
between two back-to-back passes. Treat every delta as noise until re-measured
on idle target hardware.

## Method

`scripts/bench-tuning.sh` starts a fresh `postgres:18-alpine` container per
variant on a dedicated port (default 55817; run on 55827 to avoid a port
conflict during this session) and runs only
`BenchmarkHubApply_16Workers_100Spokes` from `test/bench/` with:

- `HS_BENCH_FULL=0`, `HS_BENCH_SPOKES=16`, `HS_BENCH_STOCKTAKE_ROWS=30000`:
  16 spokes x 30,000 rows = 480,000 rows, one batch per spoke, 16 hub apply
  workers, no `429 channel_busy` retries (`busy_429=0` in every run).
- Every variant inherits the same test-container baseline flags as
  `scripts/itest-shared.sh`: `-c fsync=off -c synchronous_commit=off
  -c full_page_writes=off -c max_connections=500`, plus the variant flags in
  the table below. These flags are for test speed only and are not production
  recommendations.
- The apply benchmark itself sets transaction-local `work_mem = 64MB` in
  `sql/apply_tx_setup.sql` (default `apply.New` WorkMem). Only the hub table
  schema, `hs_channel`, and `hs_table` rows are set up; the table has a
  composite primary key and one secondary non-unique index.

The script was run twice (pass 1 and pass 2) with the same variant order.
Each cell is sustained rows/s for the 480,000-row run; delta is relative to
that pass's baseline.

| Variant | Extra `-c` flags | Pass 1 rows/s (delta) | Pass 2 rows/s (delta) | Mean rows/s (delta) |
| --- | --- | ---: | ---: | ---: |
| `baseline_sb256` | `shared_buffers=256MB` | 29,924.6 (baseline) | 55,829.7 (baseline) | 42,877.1 (baseline) |
| `sync_on_sb256` | `shared_buffers=256MB synchronous_commit=on` | 44,149.9 (+47.5%) | 48,538.6 (-13.1%) | 46,344.2 (+8.1%) |
| `sb128` | `shared_buffers=128MB` | 29,984.5 (+0.2%) | 40,443.0 (-27.6%) | 35,213.8 (-17.9%) |
| `sb1g` | `shared_buffers=1GB` | 63,654.6 (+112.7%) | 22,972.6 (-58.9%) | 43,313.6 (+1.0%) |
| `wal16g_sb256` | `shared_buffers=256MB max_wal_size=16GB` | 38,992.5 (+30.3%) | 41,916.7 (-24.9%) | 40,454.6 (-5.6%) |
| `work_mem64_sb256` | `shared_buffers=256MB work_mem=64MB` | 51,392.4 (+71.7%) | 45,471.6 (-18.6%) | 48,432.0 (+13.0%) |

Observed per-run latencies for the 30,000-row batches were 7.3 s to 20.9 s
(p50 request), i.e. 480,000 rows completed in 7.5 s to 20.9 s wall time per
variant. Baseline itself moved from 29,924.6 to 55,829.7 rows/s (1.87x)
between passes with identical settings.

Caveats that specifically undercut the deltas:

- **Noise dominates.** Every variant's two passes disagree in sign or
  magnitude by more than the apparent effect. `shared_buffers=1GB` looked
  2.1x faster in pass 1 and 2.4x slower in pass 2.
- **`synchronous_commit=on` cannot speed up apply** in a test container with
  `fsync=off`; the +47.5% / -13.1% spread reflects host load/order. With
  `fsync=on` in production, `synchronous_commit=on` adds commit flush latency;
  that cost was not measurable with this container baseline.
- **`work_mem` server setting should not affect the applier**, because
  `sql/apply_tx_setup.sql` executes
  `SELECT set_config('work_mem', $1, true)` per apply transaction with the
  applier's default `64MB`. The +71.7% / -18.6% spread is noise, consistent
  with the override.
- These tuning runs are at 16 spokes x 30,000 rows and are **not comparable**
  to the full 100-spoke, 13,000,000-row figure in `RESULTS.md`; that run also
  saw host load average between 162 and 234, far above normal, and measured
  8,554 rows/s.
- Each variant starts a fresh container, so first-touch cache, autovacuum
  state and WAL checkpoint state differ between runs.

## Recommendation list

1. **Do not change the spec section 10 starting points based on these numbers.**
   They were taken on a shared loaded host where the baseline varied 1.87x.
   Re-run `scripts/bench-tuning.sh` on idle target hardware with at least
   three alternating passes and take medians before changing defaults.
2. **Keep `wal_compression=zstd`, `checkpoint_timeout=15min` and hub
   `max_wal_size=16GB`** as the starting point. `max_wal_size=16GB` was
   within noise here (-5.6% mean) and exists to avoid checkpoint stalls
   during stocktake bursts; verify checkpoint frequency on target hardware.
3. **Use `shared_buffers=1GB` on the hub if memory allows** (and keep it
   explicitly configured rather than the default). The 128MB vs 1GB
   comparison was inconclusive here (1GB mean +1.0%, 128MB mean -17.9%, but
   both passes contradicted each other); size it on target hardware from
   working set and host memory.
4. **Keep `synchronous_commit=on` in production.** Lowering it only widens
   the crash window for committed batches; the benchmark container could not
   measure its real cost because `fsync=off`. The commit ticket remains safe
   with asynchronous commit per spec section 5, but that is a durability
   trade-off for the operator to make deliberately, not a tuning default.
5. **Leave `work_mem` at the server/role starting point and rely on the
   applier's transaction-local `work_mem=64MB`** for collapse/apply. Changing
   the server-level `work_mem` does not change applier work memory; set the
   role/session setting only if other hub queries need it.
6. **Re-validate any change against the full-size benchmark**
   (`scripts/bench-full.sh`) on target hardware, not against these 16-spoke
   tuning runs. Record target-hardware numbers in a new `RESULTS.md`; this
   file only explains the tuning method and the inconclusive shared-host
   observations.

## Hub resource isolation and stream limits (safety bounds, not benchmarked)

The hub now reserves database request classes instead of letting every
endpoint share one pool: apply (`apply_workers`, default 16), pull/ack/load
(`pull_pool_size`, default 8), hello/config/auth (`hello_pool_size`, default
8), console/admin (`admin_pool_size`, default 2), plus 4 background
connections for the janitor, metrics scrape and console sampler. The hub's
`max_connections` must cover
`apply_workers + pull_pool_size + hello_pool_size + admin_pool_size + 4`
(default 38); `hubsync doctor` checks this total. The isolation removes the
old "apply plus everything else" shared-pool contention that let pull streams
or console queries starve auth during a stocktake burst.

Push bodies are spooled to memory (up to 1 MiB per request) or a bounded temp
file under `hub.spool_dir` (system temp dir when empty), under read/write
deadlines, before taking an apply slot. `hub.max_compressed_body` (256 MiB)
caps the wire body before decompression; `hub.max_uncompressed_body` (1 GiB)
caps the decoded body; `hub.max_decompression_ratio` (500:1 after the first 64 MiB;
raised from 100:1 after a legitimate 10k-row repeated-value gzip batch
measured 92.6:1 in `TestCompressionRatio_WorstCaseLegitimateBatch`) rejects
compression bombs. The push and pull stream watchdogs default to
4096 bytes/s sustained with a 30-minute maximum request duration; aborts are
reported by `hubsync_stream_aborted_total{direction,reason}` and pool pressure
by `hubsync_db_pool_in_use{class}`, `hubsync_db_pool_limit{class}` and
`hubsync_db_pool_saturated_total{class}`.

These numbers are safe defaults, not measured tuning results: none of the
apply-throughput runs in this file exercised slow clients, spooling or the
split pools. On target hardware, size `max_uncompressed_body` and the spool
filesystem from the largest stocktake batch and available disk, and size
`pull_pool_size` / `hello_pool_size` from the fleet's concurrent streaming
and hello load. Keep total pool connections below PostgreSQL
`max_connections` (other hub replicas and application connections share the
server); if `hubsync_db_pool_saturated_total{class="control"}` stays above zero
while apply workers are busy, raise `hello_pool_size` (and PostgreSQL
`max_connections`) rather than lowering the apply count. The stream-bytes/s
and max-duration floors are deliberately low enough for slow WAN links; only
raise them after observing slow-client aborts on a link you trust.
