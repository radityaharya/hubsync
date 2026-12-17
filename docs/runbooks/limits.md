# Limits

## Purpose

What Hubsync does at its edges, as measured by the chaos suite (`test/chaos`) against a real hub, real agents and PostgreSQL 18. Every row is something that was run and observed; nothing here is extrapolated. Use it to answer "what happens if a transaction, a row, a name or a fleet is bigger than expected" and to find the knob.

## Preconditions

- Numbers come from one 12-core host with `fsync=off` Postgres (`scripts/itest-shared.sh`). Treat the times as order of magnitude, not as a benchmark.
- Reproduce with `HS_PG_PORT=<port> make itest-shared PKG='./test/chaos/...'` (about 5 minutes). Cases that reproduce a product bug are skipped with `BUG: ...`; run them with `HS_CHAOS_REPRO=1` to see the failure.

## Status

Status: measured on branch this branch. Items marked **bug** are open: they fail today and have a skipped reproduction in `test/chaos`.

## Transaction and row limits

| Limit | Value | When exceeded | Error text seen | Knob |
| --- | --- | --- | --- | --- |
| Rows captured per transaction | 500,000 (default) | The statement that crosses the line fails and the whole transaction rolls back; no `hs_txn` or `hs_outbox` row is left. Exactly 500,000 commits (row mode 20 s, statement mode 6 s to commit; 14 to 32 s until hub and spoke were equal). A savepoint rolled back returns its rows to the budget. | `ERROR: hubsync: transaction captures more than 500000 rows; commit in smaller chunks (SQLSTATE P0001)` | `ALTER DATABASE ... SET hubsync.max_txn_rows`, or `hubsync admin init --max-txn-rows` |
| Size of one captured row, row mode | 1 MiB of jsonb (largest single text value accepted: 1,048,541 bytes) | The write fails, nothing is captured. A growing `UPDATE` is rejected the same way and the old row stays. | `ERROR: hubsync: row in public.hv exceeds 1 MiB (SQLSTATE P0001)` | none (compiled into `hs_capture_row`) |
| Size of one captured row, statement mode | **bug**: no check at write time. 2 MiB and 3 MiB rows synced; 5 MiB and 10 MiB rows commit on the spoke and then cannot be pushed. | The push is refused by the hub on every attempt; the spoke batch is `failed` after its attempts (6 within 25 s) and at `max_attempts` the channel blocks behind it. Row mode rejects the same row at write time. | hub side: `apply: copy rows: too_large: line exceeds 4194304 bytes` (HTTP 413 `too_large`) | wire limit `MaxLineBytes` = 4 MiB, not configurable. Keep rows under 1 MiB; reproduction `TestChaosStatementModeOversizeRowRejectedAtWrite` |
| Table or schema name | exactly one dot between schema and table; no double quote; no control character; at most 63 bytes per part | `admin plan`, `admin apply` and `capture install` refuse the table with an error naming it; nothing is created. Names with spaces, mixed case, reserved words, quotes (`'`), backslash, commas, `$`, emoji and Cyrillic work in both capture modes. | `table name "public.a.b" must be schema-qualified as <schema>.<table> with exactly one dot; names containing a dot in the schema or table part are not supported`; `table name "public.a\"b" contains a double quote; schema and table names containing a double quote are not supported`; `table name "public.tab\tname" contains a control character` | none |
| Column named `n` or `o` in statement mode | **bug**: `n` breaks every insert sync, `o` breaks `UPDATE` | Column `n`: `hs_outbox.row_data` holds a scalar, the push loops forever, the batch stays `sent` with `attempts=0` (never failed, never blocked) and only a WARN is logged. Column `o`: the application's own `UPDATE` is rejected. `capture install` accepts both. Row mode is fine. | `agent: push trading: ... outbox: write row: wire: row payload must be a JSON object` (log); `ERROR: column reference "o" is ambiguous (SQLSTATE 42702)` | reproduction `TestChaosColumnNamedLikeTransitionAlias`; use row mode or rename the column |
| Primary key update | row mode: captured as delete of the old key plus insert of the new key, including a key swap through a temporary key in one transaction | statement mode: the `UPDATE` is refused at write time | `ERROR: hubsync: primary key of public.hv cannot change in statement mode (SQLSTATE P0001)` | capture mode per table |
| `TRUNCATE` of a synced table | blocked in both modes, also in a multi-table `TRUNCATE`, with `RESTART IDENTITY`; a table referenced by a foreign key is refused by PostgreSQL first | The statement fails, data stays; a non-synced table in the same database is not affected. The initial load is the only caller allowed to truncate. | `ERROR: hubsync: TRUNCATE is not allowed on synced table hv (SQLSTATE P0001)`; for a referenced table `ERROR: cannot truncate a table referenced in a foreign key constraint (SQLSTATE 0A000)` | none |

## Values that travel

Round-trip checked table by table (`admin verify` equality plus a text-form digest) in row and statement mode: control characters 0x01 to 0x1F and 0x7F, `\`, `\N`, `\.`, quotes and `$$`; 4-byte emoji, RTL text and bidi overrides, noncharacters; a text value of 1 MiB minus 4 KiB; jsonb nested 200 levels deep (arrays and objects), duplicate keys, unicode escapes, numbers up to 1000 digits; numeric with 1000 digits, `1e308`, `1e100000`, `-0`, `NaN`, `Infinity`; bytea of all 256 byte values and 256 KiB; `timestamptz`, `timestamp`, `date`, `interval`, `time`, `timetz` at `infinity`, `-infinity`, year 1, year 4713 BC and year 9999; float4/float8 `NaN`, `Infinity`, `5e-324`; arrays with NULL elements, empty arrays and 3-dimensional arrays; enum (with quote and unicode labels), domain, range, multirange, citext, composite and `hstore`-free misc types (uuid, inet, cidr, macaddr, money, bit, tsvector, point, box); primary keys of text with control characters, numeric/bytea/timestamptz/float composites.

Three values do **not** survive. They are open bugs with skipped reproductions in `TestChaosValues` (`BUG_*`), and `admin verify` cannot see them because it compares `to_jsonb` renderings:

| Value | What arrives on the hub |
| --- | --- |
| jsonb column holding the JSON value `null`; element `'null'::jsonb` in a `jsonb[]` | SQL `NULL` (hub row `(0,)` against spoke `(0,null)`) |
| float4 or float8 `-0` | `0` (hub `(3,0,)` against spoke `(3,-0,)`) |
| xml value with an XML declaration | the declaration is dropped (`<r>&amp;</r>` against `<?xml version="1.0"?><r>&amp;</r>`) |

## Fleet and throughput limits

| Limit | Measured | When exceeded | Knob |
| --- | --- | --- | --- |
| Channels | 50 channels with one table each (alternating row and statement mode) on 2 spokes: config and capture install took 2 to 4 s; 300 single-row transactions converged in 3 s with `agent.poll_interval` 1 s. With a 100 ms poll the 50 idle channel workers kept the two-slot gate busy and the lowest-priority channel waited 30 to 60 s for its first row (waiters are promoted after 30 s). | no error; latency only | `agent.poll_interval` (default 5 s, measured fine), `agent.max_parallel_channels` (default 2) |
| Registered spokes | 200 nodes registered on the hub, 5 running: running spokes converged; console store `Spokes(limit 500)` listed all 200 in 45 to 82 ms, `Fleet` in 26 to 51 ms, `Errors` and `SpokeDetail` of a never-seen node worked; `/metrics` returned about 38 KB (602 series); `/readyz` 200. 195 of 200 show as `disconnected`. | none seen | console `Limit` is capped at 500 per page |
| Many tiny transactions | 10,000 single-row insert transactions (plus 3,334 updates, 8 concurrent writers) committed on the spoke in 13 to 14 s; the hub was equal 1.5 to 3 s after the last commit, in 117 to 153 batches; nothing failed or stuck | none | channel `max_rows` (batch size) |
| Zero-row batch | A hub batch whose routing predicate leaves no row for a peer is marked acked and the cursor advances, the peer receives nothing and no request is sent | none | n/a |
| Spoke pushes a table without a route to the hub | The hub skips the rows (D-037.1): they are not applied, not relayed and not failed; the batch is acknowledged. The agent also stops pushing tables it knows have no route. | WARN `rows skipped: table has no enabled route from the pushing node's group to hub` once per node and table per 10 min; counter `hubsync_rows_skipped_total{channel,table,reason="no_route"}` | add a `store->hub` flow for the table in sync.yaml |

## Schema drift and failed batches

| Situation | What happens | Error text seen | Way out |
| --- | --- | --- | --- |
| Spoke has a column the hub lacks | Hub answers `schema_mismatch` (409); the spoke batch is held (`sent`, `attempts=0`, never `failed`), the hub keeps the old rows, other channels flow; the agent logs a WARN every retry | `agent: push trading: batch <id>: schema_mismatch: table public.hv: unknown column "extra"` | add the column on the hub (hub first, spec section 10); the held batch then applies |
| Hub has a column the spoke lacks | Same on the pull side: the spoke refuses the batch, the hub batch stays `sent` with `attempts=0` | `agent: pull catalog: apply batch <id>: schema_mismatch: table public.cat: unknown column "extra"` | add the column on the spoke |
| Column type changed on one side and a value does not fit the other | The whole batch fails and rolls back (nothing partial); attempts count up with backoff | `apply: apply_failed: postgres 22003` (numeric out of range) | widen the other side's column; the agent's own retry then applies the same batch, no operator step needed |
| Trigger on the spoke raises while applying a hub batch | Whole batch rolled back; the hub batch fails and after `max_attempts` blocks the channel; later changes queue behind it, other channels keep flowing | `apply: apply_failed: postgres P0001` (hub `hs_batch.last_error`) | drop the trigger, `hubsync admin batch retry <id>`, the agent re-checks the blocked channel after 5 minutes |
| Trigger raises on an application write | The application statement fails; nothing is captured | the trigger's own message | n/a |
| NOT DEFERRABLE foreign key | `admin plan` now rejects this (error `fk_not_deferrable`, was a warning until the spec section 3 rule was enforced): foreign key "kid_par_id_fkey" to public.par is not DEFERRABLE; declare it DEFERRABLE INITIALLY IMMEDIATE`. Before the rule was enforced: one batch holding [delete of child rows] plus [insert of a new parent and its new child] fails on the hub, the child upsert runs before the parent upsert, and the channel blocks. The same data without the child delete applies. | `apply: apply_failed: postgres 23503` (`insert or update on table "kid" violates foreign key constraint`, Key (par_id)=(100) is not present in table "par") | declare the key `DEFERRABLE INITIALLY IMMEDIATE`; reproduction `TestChaosNotDeferrableFKMixedBatch` |

Shapes that were run and converged without error, both capture modes: delete of every row then re-insert of the same keys in one transaction (also insert-then-delete and delete/insert/delete/insert of one key); `ON DELETE CASCADE` over four tables and three levels; a self-referencing foreign key with out-of-order insert, a two-row cycle and re-parenting; `INITIALLY DEFERRED` foreign keys inserted child-first and deleted parent-first.

## Process and Postgres faults

Real `hubsync` processes, writers running, the seed printed so a run can be replayed (`HS_CHAOS_SEED`):

| Fault | Count | Result |
| --- | --- | --- |
| `kill -9` of an agent at random points (13 of 20 with a batch in `sent`) | 20 | restarted each time; hub, both spokes and `hubsync admin verify` equal for every table; no failed batch, no dead letter, outbox drained, no duplicate `hs_applied_batch` row |
| `kill -9` of the hub while Postgres ran an apply (stocktake statements of 3,000 rows) | 10 | same |
| spoke Postgres restart: 2 clean (SIGTERM, 2.5 to 4 s), 2 crash (SIGKILL, WAL recovery, 3 to 4 s) | 4 | agent stayed up (`hello failed ... connection reset by peer`, backoff up to about 9 s), caught up, converged |
| hub Postgres restart: 1 clean, 1 crash | 2 | hub process stayed up and `/readyz` returned to 200; agents saw `internal error` on hello and push and retried with backoff; converged |

## Verification

Run the whole suite: `HS_PG_PORT=<port> make itest-shared PKG='./test/chaos/...'`. Scale knobs: `HS_CHAOS_AGENT_KILLS` (20), `HS_CHAOS_HUB_KILLS` (10), `HS_CHAOS_TINY_TXNS` (10,000), `HS_CHAOS_SEED`, `HS_CHAOS_LOG_DIR` (keep process logs), `HS_CHAOS_REPRO=1` (run the skipped bug reproductions).

## Rollback

The suite only creates throwaway databases (dropped on exit) and, for the two Postgres-restart cases, one throwaway container named `hubsync-chaos-pg-<port>` (removed on exit; `docker rm -f -v` it if a run was killed).
