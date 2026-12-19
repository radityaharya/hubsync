# Limits

## Purpose

What Hubsync does at its edges, as measured by the chaos suite (`test/chaos`) against a real hub, real agents and PostgreSQL 18. Every row is something that was run and observed; nothing here is extrapolated. Use it to answer "what happens if a transaction, a row, a name or a fleet is bigger than expected" and to find the knob.

## Preconditions

- Numbers come from one 12-core host with `fsync=off` Postgres (`scripts/itest-shared.sh`). Treat the times as order of magnitude, not as a benchmark.
- Reproduce with `HS_PG_PORT=<port> make itest-shared PKG='./test/chaos/...'` (about 5 minutes). Cases that reproduce a product bug are skipped with `BUG: ...`; run them with `HS_CHAOS_REPRO=1` to see the failure.

## Status

Status: measured on the chaos suite. Items marked **bug** are open: they fail today and have a skipped reproduction in `test/chaos`.

## Transaction and row limits

| Limit | Value | When exceeded | Error text seen | Knob |
| --- | --- | --- | --- | --- |
| Rows captured per transaction | 500,000 (default) | The statement that crosses the line fails and the whole transaction rolls back; no `hs_txn` or `hs_outbox` row is left. Exactly 500,000 commits (row mode 20 s, statement mode 6 s to commit; 14 to 32 s until hub and spoke were equal). A savepoint rolled back returns its rows to the budget. | `ERROR: hubsync: transaction captures more than 500000 rows; commit in smaller chunks (SQLSTATE P0001)` | `ALTER DATABASE ... SET hubsync.max_txn_rows`, or `hubsync admin init --max-txn-rows` |
| Size of one captured row, row mode | 1 MiB of jsonb (largest single text value accepted: 1,048,541 bytes) | The write fails, nothing is captured. A growing `UPDATE` is rejected the same way and the old row stays. | `ERROR: hubsync: row in public.hv exceeds 1 MiB (SQLSTATE P0001)` | none (compiled into `hs_capture_row`) |
| Size of one captured row, statement mode | 1 MiB of jsonb, the same limit as row mode | The write fails at capture time with the same error, nothing is captured and the row is not committed; the generated functions check `pg_column_size(to_jsonb(row))` per row before `hs_register` | `ERROR: hubsync: row in public.hv exceeds 1 MiB (SQLSTATE P0001)` | none (compiled into the generated functions); regression `TestChaosStatementModeOversizeRowRejectedAtWrite` |
| Table or schema name | exactly one dot between schema and table; no double quote; no control character; at most 63 bytes per part | `admin plan`, `admin apply` and `capture install` refuse the table with an error naming it; nothing is created. Names with spaces, mixed case, reserved words, quotes (`'`), backslash, commas, `$`, emoji and Cyrillic work in both capture modes. | `table name "public.a.b" must be schema-qualified as <schema>.<table> with exactly one dot; names containing a dot in the schema or table part are not supported`; `table name "public.a\"b" contains a double quote; schema and table names containing a double quote are not supported`; `table name "public.tab\tname" contains a control character` | none |
| Column named `n`, `o` or any generator alias in statement mode | Works in both modes | Generated SQL uses only `hs__`-prefixed aliases qualified by those aliases (`hs__n`, `hs__o`, `hs__j`, `hs__src`, ...); a table whose columns are every alias name (plus `n`, `o`, `row`, `op`, `pk`, `tg_op`) captures insert, update and delete | none | none; regressions `TestChaosColumnNamedLikeTransitionAlias`, `TestTCAP7_StatementAliasesDoNotCollide` |
| Primary key update | row mode: captured as delete of the old key plus insert of the new key, including a key swap through a temporary key in one transaction | statement mode: the `UPDATE` is refused at write time | `ERROR: hubsync: primary key of public.hv cannot change in statement mode (SQLSTATE P0001)` | capture mode per table |
| `TRUNCATE` of a synced table | blocked in both modes, also in a multi-table `TRUNCATE`, with `RESTART IDENTITY`; a table referenced by a foreign key is refused by PostgreSQL first | The statement fails, data stays; a non-synced table in the same database is not affected. The initial load is the only caller allowed to truncate. | `ERROR: hubsync: TRUNCATE is not allowed on synced table hv (SQLSTATE P0001)`; for a referenced table `ERROR: cannot truncate a table referenced in a foreign key constraint (SQLSTATE 0A000)` | none |

## Prepared transactions and deferred constraints

Prepared transactions (two-phase commit) are not supported on synced databases. `PREPARE TRANSACTION` runs the deferred commit ticket (`hs_commit_ticket`) and keeps the `hubsync.commit_ticket` advisory lock until `COMMIT PREPARED` or `ROLLBACK PREPARED`. Every capturing commit on that node queues behind it for as long as the prepared transaction stays open, which can stall all sync writes. The same happens if an application runs `SET CONSTRAINTS ALL IMMEDIATE` inside a capturing transaction: the deferred ticket trigger fires mid-transaction and holds the ticket lock for the rest of the transaction instead of releasing it at commit.

- Keep `max_prepared_transactions = 0` (the PostgreSQL default) on hub and spoke databases, and do not use two-phase commit for transactions that write synced tables.
- Do not run `SET CONSTRAINTS ALL IMMEDIATE` in transactions that write synced tables; leave the commit ticket deferred until commit.
- The stall is reproduced by `TestPreparedTransaction_HoldsCommitTicket` (run with `HS_PG_DSN` pointing at a server started with `-c max_prepared_transactions=5`; it skips on the default test container).
- `hubsync doctor` warns when `max_prepared_transactions > 0` and when `pg_prepared_xacts` is non-empty (`prepared_transactions` check). Clear an accidental prepared transaction with `COMMIT PREPARED` or `ROLLBACK PREPARED`, and disable prepared transactions with `ALTER SYSTEM SET max_prepared_transactions = 0` plus a PostgreSQL restart.

## Concurrent backfill

`hubsync admin backfill` locks each chunk's source rows `FOR SHARE` for the chunk transaction. A concurrent application update to a row in that chunk waits until the backfill chunk commits and then captures its own change with a higher commit number, so a stale backfill image can never commit after a newer application update.

## Values that travel

Round-trip checked table by table (`admin verify` equality plus a text-form digest) in row and statement mode: control characters 0x01 to 0x1F and 0x7F, `\`, `\N`, `\.`, quotes and `$$`; 4-byte emoji, RTL text and bidi overrides, noncharacters; a text value of 1 MiB minus 4 KiB; jsonb nested 200 levels deep (arrays and objects), duplicate keys, unicode escapes, numbers up to 1000 digits; numeric with 1000 digits, `1e308`, `1e100000`, `-0`, `NaN`, `Infinity`; bytea of all 256 byte values and 256 KiB; `timestamptz`, `timestamp`, `date`, `interval`, `time`, `timetz` at `infinity`, `-infinity`, year 1, year 4713 BC and year 9999; float4/float8 `NaN`, `Infinity`, `5e-324`; arrays with NULL elements, empty arrays and 3-dimensional arrays; enum (with quote and unicode labels), domain, range, multirange, citext, composite and `hstore`-free misc types (uuid, inet, cidr, macaddr, money, bit, tsvector, point, box); primary keys of text with control characters, numeric/bytea/timestamptz/float composites.

All of the values above survive a round trip in both capture modes, including the three that used to be lost: a jsonb column holding the JSON value `null` and a `jsonb[]` element `'null'::jsonb` (carried under the fidelity marker `hs_fx_key()` and applied as the JSON null literal), float4/float8 `-0`, and an XML declaration. `admin verify` folds `hs_fx_text(t)` into the row checksum, so these differences are detected and reported as changed keys. Covered by `TestChaosValues`, `TestTAPPLY_FidelityBothPaths`, `TestM4Verify_FidelitySeesHiddenDifferences`. One remaining limit: an `xml[]` array's text output drops the declaration before any cast can see it, so `xml[]` elements are not covered. `admin verify` also pins `standard_conforming_strings = on` in both read transactions, the hub's per-table snapshot COPY transaction pins it too, and the hub's incremental pull transactions (outbox cutter cut, batch count/content read and ack), `admin plan`'s filter `EXPLAIN` transactions and the console's spoke-detail batch lookup pin it as well, so a legal identifier or filter literal containing a backslash is parsed identically even when a session defaults it off; a table or primary-key column name containing verify's placeholder text is inserted verbatim (single-pass substitution).

## Fleet and throughput limits

| Limit | Measured | When exceeded | Knob |
| --- | --- | --- | --- |
| Channels | 50 channels with one table each (alternating row and statement mode) on 2 spokes: config and capture install took 2 to 4 s; 300 single-row transactions converged in 3 s with `agent.poll_interval` 1 s. With a 100 ms poll the 50 idle channel workers kept the two-slot gate busy and the lowest-priority channel waited 30 to 60 s for its first row (waiters are promoted after 30 s). | no error; latency only | `agent.poll_interval` (default 5 s, measured fine), `agent.max_parallel_channels` (default 2) |
| Registered spokes | 200 nodes registered on the hub, 5 running: running spokes converged; console store `Spokes(limit 500)` listed all 200 in 45 to 82 ms, `Fleet` in 26 to 51 ms, `Errors` and `SpokeDetail` of a never-seen node worked; `/metrics` returned about 38 KB (602 series); `/readyz` 200. 195 of 200 show as `disconnected`. | none seen | console `Limit` is capped at 500 per page |
| Many tiny transactions | 10,000 single-row insert transactions (plus 3,334 updates, 8 concurrent writers) committed on the spoke in 13 to 14 s; the hub was equal 1.5 to 3 s after the last commit, in 117 to 153 batches; nothing failed or stuck | none | channel `max_rows` (batch size) |
| Zero-row batch | A hub batch whose routing predicate leaves no row for a peer is marked acked and the cursor advances, the peer receives nothing and no request is sent | none | n/a |
| Spoke pushes a table without a route to the hub | The hub skips the rows (D-037.1): they are not applied, not relayed and not failed; the batch is acknowledged. The agent also stops pushing tables it knows have no route; the hub writes `hs_meta` `push_skipped:<node_id>` for the console. | WARN `rows skipped: table has no enabled route from the pushing node's group to hub` once per node and table per 10 min, ERROR-level hourly summary; counter `hubsync_rows_skipped_total{channel,table,reason="no_route"}` | add a `store->hub` flow for the table in sync.yaml |

## Hub request and resource limits

These are safe defaults enforced by `hubsync hub`; all are configured under `hub:` in the hub config file (spec section 10). Stream watchdog aborts are counted in `hubsync_stream_aborted_total{direction,reason}`.

| Limit | Default | When exceeded | Error / metric | Knob |
| --- | --- | --- | --- | --- |
| Compressed push body | 256 MiB, checked before decompression | The hub stops reading once the wire body passes the cap; the body is not decompressed or spooled and no apply slot is taken | `413 too_large`; `hubsync_db_pool_saturated_total` is not touched | `hub.max_compressed_body` |
| Uncompressed push body | 1 GiB | The decoded body is capped while spooling, before header validation and admission | `413 too_large` | `hub.max_uncompressed_body` |
| Decompression ratio | 500:1 after the first 64 MiB | A tiny compressed body expanding past the ratio is rejected while spooling, before admission. The default was raised from 100:1 because a legitimate 10,000-row batch with ten repeated 200-byte column values measured 92.6:1 with gzip (`TestCompressionRatio_WorstCaseLegitimateBatch`); 500:1 keeps headroom while still rejecting typical zip bombs. The first 64 MiB decoded are exempt because a batch of a few 1 MiB rows of repetitive text compresses past 1000:1 (`TestChaosLimitSingleRowSizes`, `TestPush_DecompressionRatioAllowsMaxRows`) | `413 too_large` | `hub.max_decompression_ratio` (0 disables) |
| Push stream watchdog | at least 4096 bytes/s sustained, at most 30 min per request | A stalled or slow upload hits its read deadline while being spooled; the connection is closed and the spool file removed. No apply worker, database connection or transaction was taken | `503 unavailable`; `hubsync_stream_aborted_total{direction="push",reason="slow"}` or `reason="max_duration"` | `hub.push_min_bytes_per_sec`, `hub.push_max_duration` |
| Push spool | 1 MiB in memory, then a temp file of at most `max_uncompressed_body` | Slow links cost bounded memory/disk instead of apply capacity; spool files are removed after the request | n/a | `hub.spool_dir` (empty = system temp dir) |
| Pull stream watchdog | at least 4096 bytes/s per write, at most 30 min per request | A client that stops reading hits its write deadline; the stream panics/aborts the connection and rolls back the repeatable-read transaction | `hubsync_stream_aborted_total{direction="pull",reason="slow"}` or `reason="max_duration"` | `hub.pull_min_bytes_per_sec`, `hub.pull_max_duration` |
| Failed-auth rate limit | per remote IP: burst 60, 10/s refill; per (remote IP, node id) pair: burst 30, 5/s refill | Only failed requests (bad/missing credentials, unknown nodes, or mismatched tokens) consume tokens and can be answered with `429 channel_busy` and `Retry-After`; checking and consuming both buckets is one atomic step, so a concurrent burst cannot outrun either budget; unknown node ids are cached negatively for 30 s. A request presenting a valid current or `token_grace` previous token always authenticates and is never rejected by these buckets, even when they are empty. Node-id budgets are keyed per IP pair, so one attacker IP cannot lock out a node from another IP | `429 channel_busy` with `Retry-After` | compiled defaults (restart clears buckets) |
| Hub database request classes | apply = `apply_workers` (16); pull/ack/load = `pull_pool_size` (8); hello/config/auth = `hello_pool_size` (8); console/admin = `admin_pool_size` (2); plus 4 background connections | A full class is rejected without waiting for another class; apply saturation cannot take the auth/hello connections, and slow pull streams cannot take apply or auth slots | `429 channel_busy`; `hubsync_db_pool_in_use{class}`, `hubsync_db_pool_limit{class}`, `hubsync_db_pool_saturated_total{class}` | `hub.apply_workers`, `hub.pull_pool_size`, `hub.hello_pool_size`, `hub.admin_pool_size` |
| Hello when control pool is full | `hub.hello_pool_size` concurrent hello/config/auth slots | `/v1/hello` and `/v1/config` answer `429 channel_busy` with `Retry-After: 1` instead of queueing; agents add jitter to their retry wait | `429 channel_busy`; `hubsync_db_pool_saturated_total{class="control"}` | `hub.hello_pool_size` |
| Per-store channel backlog | `hub.channel_backlog_limit` (default 2,000,000) | Before admission, a store's `/v1/push` on a channel is rejected while the sum of `hs_txn.row_count` of all committed hub transactions on that channel above that active store's `acked_no` exceeds the limit (result cached 5 s per store and channel). The sum includes every committed transaction on the channel whether or not its rows are routed to that store, including transactions the hub relayed from rows that store itself originated; other stores' cursors are not counted, and pulls stay open to drain it. If that store's pull on the channel is stuck or blocked, the backlog cannot drain and its pushes on the channel stay rejected too. | `429 channel_busy` with `Retry-After: 30`; compare `hs_txn` `row_count` for the channel with that store's `hs_cursor.acked_no` | `hub.channel_backlog_limit` |

The hub database pool is sized to `apply_workers + pull_pool_size + hello_pool_size + admin_pool_size + 4`; `hubsync doctor` checks PostgreSQL `max_connections` against that total.

### Auth rate limiting and proxy/NAT addresses

Two known limits of the failed-auth limiter (deferred, not fixed):

- **It does not save database lookups.** A request is charged against its IP and (IP, node id) budgets only after `TokenHash` has run and the token failed, so that a valid token can never be refused by an empty bucket. A flood of wrong tokens for real node ids therefore still costs one control-class lookup each until the bucket answers `429`; after that the limiter rejects before the next lookup only for unknown node ids (negative cache). The lookups are bounded by `hub.hello_pool_size` (control class), so the flood cannot take apply or pull connections, but it can make `hello` and `auth` answer `429 channel_busy` for other nodes while it lasts.
- **A new node may wait up to 30 s.** If an agent contacts the hub before `admin node register` (or its token rotation) has committed, the hub caches the node id as unknown for 30 s, and `admin node register` runs in another process, so it cannot clear the hub's cache. Requests during that window get `401`, and the agent backs off for 5 minutes after an unauthorized `hello`. Workaround: add the node before starting its agent, or restart the agent (or the hub, which clears the cache) after adding it.

The hub's public auth limiter identifies a client by the TCP peer address (`RemoteAddr`) only: `X-Forwarded-For`, `X-Real-IP` and other forwarding headers are ignored for the public listener, and there is **no** `trusted_proxies`-style configuration for the public listener. (The console login throttle is separate and does honour `hub.console.trusted_proxies`; see [console](console.md).) Behind a load balancer or retail NAT, every agent shares the proxy/NAT address and therefore one per-IP failed-auth bucket. Valid tokens are never rejected by the limiter, so ordinary sync from the shared address is unaffected; however, failed-auth attempts from one node can consume the shared per-IP failure budget for other nodes behind the same address and cause failures to be answered with `429 channel_busy` sooner. To preserve per-agent addresses, put an L4 pass-through proxy in front of the public listener (terminate TLS on the hub or pass traffic through without rewriting the source address) rather than an HTTP proxy that hides client addresses; do not enable forwarded-header trust because no trusted-proxy setting exists for the public listener.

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
