# Hubsync: hub-and-spoke Postgres sync engine in Go (engineering spec)

Dec 16, 2026 · @Raditya Harya · as built, schema version 17 (December 2026)

This document describes the system as built. Every section is implemented and tested; section 13 lists what each milestone delivered and the one release gate still open, and section 15 lists the risks and the decisions left to the operator.

## 1. Overview

Hubsync is a Go service that replicates row-level changes between one central PostgreSQL hub and many spoke PostgreSQL databases (stores, branches) over HTTPS, with store-and-forward delivery. It is a Postgres-only, purpose-built subset of SymmetricDS, designed so that most "multi-master" traffic becomes two one-way flows governed by ownership rules instead of a conflict-resolution engine.

### Goals

- Spoke to hub and hub to spoke sync, with per-table routing rules.
- Optional hub relay: a change from spoke A reaches spoke B through the hub.
- Survive unreliable WAN links: spokes initiate every connection; batches are resumable and idempotent.
- Avoid conflicts by data ownership; use last-write-wins only on a few explicitly shared tables.
- No Postgres extensions: plain SQL, triggers and `pgx`, so it runs on RDS, Cloud SQL, Azure and self-managed Postgres.
- Observable: per-node lag, batch state and error counters exposed as Prometheus metrics.

### Non-goals for v1

- Databases other than PostgreSQL 14 or newer.
- Automatic DDL replication (schema changes ship through the deploy pipeline, see section 10).
- Tables without a primary key, partitioned tables, large objects and `TRUNCATE`.
- A general-purpose web application or end-user UI (an optional embedded operations console ships on the hub; section 10), multiple hubs or cascading hubs, CRDTs, sub-second latency.

### Design targets

These are the sizing assumptions the system was built and tested against; section 12 records what was measured.

| Target | Value |
| --- | --- |
| Spokes per hub | up to 500 |
| Sustained writes per spoke, normal trading | 50 rows/s |
| Stocktake burst per spoke | 100,000 count lines, then one posting transaction of 30,000 adjustment rows |
| Stores running a stocktake on the same night | up to 100 |
| Aggregate hub apply throughput | 10,000 rows/s sustained; a 13 million row stocktake night drains in under 30 minutes |
| End-to-end latency, `trading` channel, link up | p95 under 30 s, including during a stocktake night |
| Longest tolerated spoke outage | 7 days, no manual repair |
| Capture overhead | row mode at most 3x the bare time of a single-row write (the trigger adds one outbox insert and one ticket row, so a 15% target cannot be met by this design); statement mode under 2x the bare statement time on a 30,000-row update |

### Glossary

| Term | Meaning |
| --- | --- |
| Node | One Postgres database plus its Hubsync process, identified by `node_id` such as `hub` or `store-017` |
| Node group | Nodes with the same role: `hub` or `store` |
| Outbox | Per-node table `hs_outbox` where triggers record row changes |
| Batch | An ordered slice of outbox rows for one peer, identified by a `batch_id` |
| Cursor | Per-peer position that says which outbox rows are already acknowledged |
| Origin | The `node_id` where a change was first captured; it never changes during relay |
| Owner | The node group allowed to write a given table or row range |
| Relay | The hub re-captures an incoming change so other spokes receive it |

### Key decisions

| Decision | Choice | Reason | Status |
| --- | --- | --- | --- |
| Capture | Triggers write to a day-partitioned outbox table: row-level triggers for small tables, statement-level triggers with transition tables for bulk tables | Works on managed Postgres; no replication slot retaining WAL during outages; bulk statements cost one set-based insert instead of one call per row | accepted; replica-role bypass fixed, trigger DDL by a privileged role is detect-only (section 15, [logical-decoding backend](design/logical-decoding-backend.md)) |
| Ordering | A commit ticket, taken at commit under a per-node lock, gives each capturing transaction a commit number in true commit order | Sequence and transaction-id cursors can skip rows or reorder writes to the same row (section 5); this avoids both without logical decoding | accepted; ceiling measured at 1,340 to 3,000 commits/s (section 12) |
| Batch boundaries | A batch holds whole transactions only, never part of one | The receiver never applies half a transaction, for example half a stocktake posting | accepted |
| Channels | Each synced table belongs to one channel with its own cursor, priority and workers | A stocktake burst cannot delay sales; channels sync in parallel | accepted |
| Transport | Spoke-initiated HTTPS, newline-delimited JSON, zstd (gzip fallback), streamed | Passes NAT and firewalls; large batches never sit in memory | accepted |
| Apply | Stream the batch into a staging table with `COPY`, collapse to the last change per key, apply set-based per table; fall back to row-by-row where order matters | Same final state as replaying every change, at a fraction of the cost | accepted |
| Idempotency | `hs_applied_batch` row written in the same transaction as the data | Retries and duplicates are harmless | accepted |
| Conflicts | Ownership first; timestamp last-write-wins on shared tables | Smallest mechanism that is safe for retail-style flows | accepted, hardened: `hs_touch` is monotonic, a losing LWW row makes the hub relay its winner back, `updated_at` beyond `hub.lww_max_future_skew` is rejected (migration 00010, `internal/apply/relay.go`, `internal/apply/lww.go`); wall-clock skew still decides winners, see [hub-assigned versions](design/hub-assigned-versions.md) |
| Hub state | All durable state in Postgres; hub processes stateless | Horizontal scale and simple HA | accepted |
| Origin trust | The hub requires every pushed row's `origin` to equal the authenticated node and, for tables with `owner_key`, the key value to equal the node's `owner_id` | The origin suppresses echo and attributes conflicts, so the hub must not trust the payload | accepted (`internal/apply/ownership.go`, migration 00008) |
| Purge vs paused nodes | The purge floor covers `active` store peers, plus `disabled` and `blocked` store peers while they are online within `max_outbox_age`; an `active` or `loading` peer offline past `max_outbox_age` is moved to `needs_load`, while `disabled`/`blocked` peers keep their status and leave the floor by the same age cutoff; the cutter refuses a cursor behind purged history (`409 reload_required`) and a later unblock or resume with a stale cursor forces a load | A paused node must not lose unsent history while it is within `max_outbox_age`, a long-offline paused or blocked node must not hold partitions forever or be silently unblocked, and a gap must never be acknowledged silently | accepted (`sql/janitor_purge_peer_acked.sql`, `sql/janitor_purge_mark_offline.sql`, `internal/outbox/cutter.go`, `docs/runbooks/node-lifecycle.md`) |
| Hub push ingress | `/v1/push` spools and validates the body under stream deadlines before taking an admission slot and a database connection; request classes (apply, pull, control, admin) have separate slot limits | A slow link costs spool space, not an apply worker | accepted, partial: apply still runs inside the request, and a slow pull holds a pull-class slot and snapshot; see [ingest/apply split](design/ingest-apply-split.md) |

## 2. Architecture

Every node runs the same binary, `hubsync`, in one of two roles: `hub` (HTTP server, many peers) or `agent` (HTTP client, one peer: the hub). Each node owns a local PostgreSQL database holding the application tables plus Hubsync's control tables, all prefixed `hs_`.

*Diagram: Spokes call the hub over HTTPS; each node keeps its state in its own Postgres (architecture · one spoke node and the hub node)*

Each agent initiates every connection to the hub. The hub runs as stateless workers in front of one Postgres primary with a standby, and a spoke needs only outbound HTTPS.

### Components

| Component | Runs on | Responsibility |
| --- | --- | --- |
| Capture triggers | every node, inside Postgres | Write outbox rows and register the transaction in `hs_txn`, in the same transaction as the change |
| Commit ticket | every node, inside Postgres | Assign each capturing transaction its commit number at commit time (section 5) |
| Outbox reader | every node | Cut the next batch of whole transactions per peer and channel |
| Router | hub | Decide which target nodes receive each outbox row |
| Sender and receiver | hub and agent | Stream batches over HTTPS: the agent pushes its batches and pulls the hub's, per channel |
| Applier | every node | Stage, collapse and apply a batch in one transaction, record `batch_id`, write relay rows, then ack |
| Loader | hub and agent | Initial load and resync using `COPY` and backfill |
| Janitor | every node | Create outbox partitions ahead of time, drop fully acked ones, clean batch records |
| Admin CLI | operator | Register nodes, plan and apply the sync config (channels, tables, routes), install triggers, inspect lag, retry or skip batches |

### Data flow for one change, spoke to spoke

1. An application transaction writes to spoke tables. Capture triggers insert outbox rows with `origin = store-017` and register the transaction in `hs_txn`. At commit, the transaction takes the node's commit ticket and receives the next commit number.
2. The agent cuts batches of whole transactions per channel, in commit-number order, and pushes them to the hub.
3. The hub applier streams each batch into a staging table and applies it in one transaction. For relay tables it also writes the rows into the hub outbox itself, keeping the original `origin`. That hub transaction takes the hub's commit ticket like any other.
4. The hub router assigns hub outbox rows to target nodes per channel, never back to the origin.
5. Each target agent pulls its pending batch per channel, applies it, and acks. The hub then advances that node's cursor for that channel.

### Deployment

- Hub: two or more stateless `hubsync hub` processes behind a TCP or HTTPS load balancer, one PostgreSQL primary with a streaming standby.
- Spoke: one `hubsync agent` process next to the store's Postgres. It needs outbound HTTPS to the hub and nothing inbound.
- All timestamps are UTC. Clocks are NTP-synchronised; this matters only for last-write-wins tables.

## 3. Data model

All control tables live in the application database of each node, in schema `public`, prefixed `hs_`. They are created by embedded `goose` migrations (`migrations/`), never by hand. The DDL below is normative; column names and constraints are part of the contract.

```sql
CREATE TABLE hs_meta (
  key   text PRIMARY KEY,            -- node_id, schema_version, config_version
  value text NOT NULL
);

CREATE TABLE hs_node (               -- hub is the source of truth; agents keep only their own row
  node_id        text PRIMARY KEY,
  node_group     text NOT NULL,      -- 'hub' | 'store'
  token_hash     bytea,              -- sha256 of the node's API token (hub only)
  status         text NOT NULL DEFAULT 'needs_load'
                 CHECK (status IN ('needs_load','loading','active','blocked','disabled')),
  schema_version int,
  last_seen      timestamptz,
  owner_id       text NOT NULL,      -- defaults to node_id; ownership key compared on push
  created_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE hs_channel (
  channel     text PRIMARY KEY CHECK (channel ~ '^[a-z][a-z0-9_]{0,30}$'),
  priority    int NOT NULL DEFAULT 100,          -- lower is served first
  max_rows    int NOT NULL DEFAULT 20000,        -- soft batch size
  max_bytes   bigint NOT NULL DEFAULT 33554432,  -- soft batch estimate, 32 MiB of captured row-image pg_column_size (not wire bytes)
  reserved_workers int NOT NULL DEFAULT 0,       -- hub apply workers kept for this channel
  enabled     boolean NOT NULL DEFAULT true
);

CREATE TABLE hs_table (              -- one row per synced table, on every node
  table_name    text PRIMARY KEY,    -- canonical <schema>.<relname>, unquoted, e.g. public.stocktake_line (see Table names)
  channel       text NOT NULL REFERENCES hs_channel,
  capture_mode  text NOT NULL CHECK (capture_mode IN ('row','statement')),
  pk_cols       text[] NOT NULL,
  owner_key     text                 -- optional column name; value must equal pushing node's owner_id
);

CREATE TABLE hs_route (
  route_id     bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  table_name   text NOT NULL REFERENCES hs_table,
  from_group   text NOT NULL,        -- group of the origin node
  to_group     text NOT NULL,        -- group of the target node
  filter_expr  text,                 -- SQL boolean over o.row_data, o.pk, o.op, :target (section 6)
  lww          boolean NOT NULL DEFAULT false,
  enabled      boolean NOT NULL DEFAULT true,
  UNIQUE (table_name, from_group, to_group)
);

CREATE SEQUENCE hs_outbox_seq CACHE 1000;   -- orders rows inside one transaction only
CREATE SEQUENCE hs_commit_seq CACHE 1;      -- commit numbers, taken under the commit ticket lock

CREATE TABLE hs_txn (                -- one row per capturing transaction and channel
  day        date NOT NULL DEFAULT (now() AT TIME ZONE 'UTC')::date,  -- transaction start day
  txid       xid8 NOT NULL DEFAULT pg_current_xact_id(),
  channel    text NOT NULL,
  commit_no  bigint,                 -- set at commit (section 5); never NULL once visible to others
  row_count  int NOT NULL DEFAULT 0, -- rows this transaction captured in this channel
  byte_count bigint NOT NULL DEFAULT 0, -- estimated summed pg_column_size of captured row images (pre-fidelity merge; not wire size)
  started_at timestamptz NOT NULL DEFAULT now(),  -- transaction start time: peer lag metric
  PRIMARY KEY (day, txid, channel)
) PARTITION BY RANGE (day);
CREATE INDEX ON hs_txn (channel, commit_no);

CREATE TABLE hs_outbox (
  day          date NOT NULL DEFAULT (now() AT TIME ZONE 'UTC')::date,
  seq          bigint NOT NULL DEFAULT nextval('hs_outbox_seq'),
  txid         xid8 NOT NULL DEFAULT pg_current_xact_id(),
  channel      text NOT NULL,
  origin       text NOT NULL,        -- node_id where the change was first captured
  table_name   text NOT NULL,
  op           char(1) NOT NULL CHECK (op IN ('I','U','D')),
  pk           jsonb NOT NULL,
  row_data     jsonb NOT NULL,       -- full new row (I, U) or full old row (D)
  PRIMARY KEY (day, seq)
) PARTITION BY RANGE (day);
CREATE INDEX ON hs_outbox (txid, channel, seq);
-- the janitor keeps daily partitions of hs_txn and hs_outbox for today and 3 days ahead;
-- DEFAULT partitions catch anything else and raise an alert when not empty
CREATE TABLE hs_txn_default    PARTITION OF hs_txn    DEFAULT;
CREATE TABLE hs_outbox_default PARTITION OF hs_outbox DEFAULT;

CREATE TABLE hs_cursor (             -- kept by the SENDING side
  peer        text NOT NULL,         -- target node_id on the hub; 'hub' on an agent
  channel     text NOT NULL,
  acked_no    bigint NOT NULL DEFAULT 0,   -- every transaction with commit_no <= acked_no is acked
  updated_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (peer, channel)
);

CREATE TABLE hs_batch (              -- kept by the SENDING side; content is never copied
  batch_id    uuid PRIMARY KEY,
  peer        text NOT NULL,
  channel     text NOT NULL,
  from_no     bigint NOT NULL,       -- exclusive
  to_no       bigint NOT NULL,       -- inclusive: the batch is every routed row of transactions in (from_no, to_no]
  txn_count   int NOT NULL,
  row_count   int NOT NULL,          -- before routing; the sent count can be lower
  status      text NOT NULL CHECK (status IN ('ready','sent','acked','failed')),
  attempts    int NOT NULL DEFAULT 0,
  last_error  text,
  created_at  timestamptz NOT NULL DEFAULT now(),
  acked_at    timestamptz
);
-- stop-and-wait: at most one unacked batch per peer and channel
CREATE UNIQUE INDEX hs_batch_one_open ON hs_batch (peer, channel)
  WHERE status IN ('ready','sent','failed');

CREATE TABLE hs_applied_batch (      -- kept by the RECEIVING side
  peer        text NOT NULL,
  batch_id    uuid NOT NULL,
  applied_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (peer, batch_id)
);

CREATE TABLE hs_conflict_log (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  at          timestamptz NOT NULL DEFAULT now(),
  table_name  text NOT NULL,
  pk          jsonb NOT NULL,
  origin      text NOT NULL,
  decision    text NOT NULL,         -- 'incoming_won' | 'local_won'
  local_row   jsonb,
  incoming    jsonb NOT NULL
);

CREATE TABLE hs_dead_letter (        -- only used when on_row_error = dead_letter
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  at          timestamptz NOT NULL DEFAULT now(),
  batch_id    uuid NOT NULL,
  commit_no   bigint NOT NULL,       -- whole transactions are dead-lettered, never single rows
  error       text NOT NULL,
  rows        jsonb NOT NULL
);
```

### Table names

There is one canonical spelling of a table name everywhere Hubsync stores or compares it (`hs_table.table_name`, `hs_outbox.table_name`, wire rows, `hs_stage`, `sync.yaml` keys and route tables, routing predicates): the schema name and the relation name exactly as in the catalog, joined by one dot, with no quoting, for example `app.order`, `public.Mixed Case`, `select.user`. Quoting (`pgx.Identifier.Sanitize`, `format('%I')`) is applied only where SQL text is built. A schema or relation name that contains a dot or a double quote cannot be split back unambiguously in this spelling, so `hubsync admin plan` and `apply`, `capture install` and the capture generator reject such a table with an error naming it (D-028 item 5).

### Rules for application tables

- Every synced table has a primary key and is registered in `hs_table` with one channel. Multi-writer keys are never serial: use `(site_id, local_id)`, UUIDv7, or another globally unique value.
- Foreign keys between synced tables stay inside one channel and are `DEFERRABLE INITIALLY IMMEDIATE` so the applier can defer them per batch. `hubsync admin plan` rejects a sync config that breaks this.
- Tables in statement capture mode have immutable primary keys; the capture trigger raises if a statement changes one. `hubsync admin plan` rejects an outgoing foreign key whose referential action rewrites referencing columns (`ON UPDATE CASCADE`, `ON UPDATE SET NULL`, `ON UPDATE SET DEFAULT`, `ON DELETE SET NULL`, `ON DELETE SET DEFAULT`, respecting a `SET NULL`/`SET DEFAULT` column list on delete) when those columns include a statement-mode table's primary key, because PostgreSQL runs an `UPDATE` on the referencing table: cascade changes the key, set default resets it and set null violates `NOT NULL`. `ON DELETE CASCADE` deletes child rows and is captured as deletes.
- One transaction captures at most `hubsync.max_txn_rows` rows (default 500,000). Bulk jobs commit in chunks; a stocktake posting of 30,000 rows fits easily.
- Tables on a last-write-wins route carry columns named exactly `updated_at timestamptz NOT NULL` and `updated_by text NOT NULL`, maintained by `hs_touch()` (section 8), and use soft delete (`deleted_at`) instead of `DELETE`; quoted mixed-case column names do not match (`admin plan` reports `lww_columns_missing`).
- Columns used in a route `filter_expr` are immutable after insert.
- New columns must be nullable or have a `DEFAULT` (section 10, migrations).

### Invariants

- Outbox rows and the `hs_txn` registration commit in the same transaction as the application change; a rolled-back change or savepoint leaves neither behind.
- On one node, a lower commit number always means an earlier commit, and a reader that sees commit number K also sees every lower number that was not aborted (section 5).
- A batch contains whole transactions. `hs_batch` stores the commit-number range, not the rows; resending it returns the same rows.
- `hs_cursor.acked_no` only moves forward, and only after the peer has acked a batch.
- An outbox partition is dropped only when every transaction in it is acked by every store peer holding the purge floor for its channel (section 5) and no transaction that started on that day is still open.

## 4. Capture

Capture runs inside the application's own transaction in one of two modes, chosen per table in `hs_table.capture_mode`. Row mode uses one generic per-row trigger and suits small or rarely bulk-written tables. Statement mode uses generated per-statement triggers with transition tables and suits bulk tables such as stocktake lines and stock adjustments: a 30,000-row statement becomes one set-based `INSERT ... SELECT` instead of 30,000 trigger calls. Both modes register the transaction with `hs_register(channel, rows, bytes)`, which feeds the commit ticket (section 5) and records the batch limits' row and uncompressed byte totals.

```sql
-- Called by every capture trigger. Registers the transaction once per channel,
-- enforces the row limit, accumulates row and captured-image byte counts, and
-- enforces the cross-channel policy. Older generated statement-mode functions
-- still call the 2-argument legacy signature, which records 0 bytes.
CREATE FUNCTION hs_register(p_channel text, p_rows bigint, p_bytes bigint) RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  chans   text   := coalesce(pg_catalog.current_setting('hubsync.txn_channels', true), '');
  rows_k  text   := 'hubsync.rows_' || p_channel;
  bytes_k text   := 'hubsync.bytes_' || p_channel;
  total   bigint := coalesce(nullif(pg_catalog.current_setting('hubsync.txn_rows', true), ''), '0')::bigint + p_rows;
BEGIN
  IF total > pg_catalog.current_setting('hubsync.max_txn_rows')::bigint THEN
    RAISE EXCEPTION 'hubsync: transaction captures more than % rows; commit in smaller chunks',
      pg_catalog.current_setting('hubsync.max_txn_rows');
  END IF;
  PERFORM pg_catalog.set_config('hubsync.txn_rows', total::text, true);
  PERFORM pg_catalog.set_config(rows_k,
    (coalesce(nullif(pg_catalog.current_setting(rows_k, true), ''), '0')::bigint + p_rows)::text, true);
  PERFORM pg_catalog.set_config(bytes_k,
    (coalesce(nullif(pg_catalog.current_setting(bytes_k, true), ''), '0')::bigint + p_bytes)::text, true);
  IF NOT (p_channel = ANY (pg_catalog.string_to_array(chans, ','))) THEN
    IF chans <> '' AND pg_catalog.current_setting('hubsync.cross_channel') = 'reject' THEN
      RAISE EXCEPTION 'hubsync: one transaction may not write channels % and %', chans, p_channel;
    END IF;
    PERFORM pg_catalog.set_config('hubsync.txn_channels', pg_catalog.ltrim(chans || ',' || p_channel, ','), true);
    INSERT INTO public.hs_txn (channel) VALUES (p_channel);     -- its commit ticket fires at commit
  END IF;
END $$;

-- Row mode. TG_ARGV[0] = channel; TG_ARGV[1..] = primary key column names.
-- Migration 00007 adds hs_fx_marker/hs_fx_merge so values that to_jsonb cannot
-- represent (float -0, an XML declaration, jsonb null) keep their exact form.
CREATE FUNCTION hs_capture_row() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  ch  text := TG_ARGV[0];
  org text := pg_catalog.current_setting('hubsync.node_id');
  tbl text := TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME;           -- canonical, unquoted (section 3, Table names)
  jn jsonb; jo jsonb; new_pk jsonb := '{}'; old_pk jsonb := '{}'; sz bigint; old_sz bigint; i int;
BEGIN
  IF public.hs_applying() THEN RETURN NULL; END IF;
  IF TG_OP <> 'DELETE' THEN jn := pg_catalog.to_jsonb(NEW); END IF;
  IF TG_OP <> 'INSERT' THEN jo := pg_catalog.to_jsonb(OLD); END IF;
  IF TG_OP = 'UPDATE' AND jo = jn
     AND public.hs_fx_marker(OLD, jo) IS NOT DISTINCT FROM public.hs_fx_marker(NEW, jn) THEN RETURN NULL; END IF;  -- no-op update
  sz := pg_catalog.pg_column_size(coalesce(jn, jo));
  IF sz > 1048576 THEN
    RAISE EXCEPTION 'hubsync: row in % exceeds 1 MiB', tbl;
  END IF;
  FOR i IN 1 .. TG_NARGS - 1 LOOP
    IF jn IS NOT NULL THEN new_pk := new_pk || pg_catalog.jsonb_build_object(TG_ARGV[i], jn -> TG_ARGV[i]); END IF;
    IF jo IS NOT NULL THEN old_pk := old_pk || pg_catalog.jsonb_build_object(TG_ARGV[i], jo -> TG_ARGV[i]); END IF;
  END LOOP;
  IF TG_OP <> 'DELETE' THEN jn := public.hs_fx_merge(NEW, jn); END IF;
  IF TG_OP = 'UPDATE' AND old_pk <> new_pk THEN                       -- key change
    old_sz := pg_catalog.pg_column_size(jo);
    jo := public.hs_fx_merge(OLD, jo);
    INSERT INTO public.hs_outbox (channel, origin, table_name, op, pk, row_data)
    VALUES (ch, org, tbl, 'D', old_pk, jo), (ch, org, tbl, 'I', new_pk, jn);
    PERFORM public.hs_register(ch, 2, sz + old_sz);
  ELSIF TG_OP = 'DELETE' THEN
    jo := public.hs_fx_merge(OLD, jo);
    INSERT INTO public.hs_outbox (channel, origin, table_name, op, pk, row_data)
    VALUES (ch, org, tbl, 'D', old_pk, jo);
    PERFORM public.hs_register(ch, 1, sz);
  ELSE
    INSERT INTO public.hs_outbox (channel, origin, table_name, op, pk, row_data)
    VALUES (ch, org, tbl, pg_catalog.left(TG_OP, 1), new_pk, jn);
    PERFORM public.hs_register(ch, 1, sz);
  END IF;
  RETURN NULL;
END $$;

-- Statement mode, generated per table by
--   hubsync admin capture install --table public.stocktake_line --mode statement
-- (primary key: store_id, stocktake_id, line_no)
-- Every generated identifier is prefixed hs__ and every column is qualified, so
-- a user column named n, o, row, pk, tg_op or hs__* cannot shadow an alias. The
-- shown UPDATE filter is the to_jsonb fallback (used when a column type lacks
-- a safe btree equality operator); otherwise ROW(hs__n.*) IS DISTINCT FROM
-- ROW(hs__o.*). hs_fx_has/hs_fx_marker/hs_fx_key/hs_fx_text and hs_fx_col come
-- from migration 00007.
CREATE FUNCTION public.hs_cap_stocktake_line_ins() RETURNS trigger LANGUAGE plpgsql SET jit = off SET standard_conforming_strings = on SET search_path = pg_catalog, public, pg_temp AS $$
DECLARE hs__cnt bigint; hs__max bigint; hs__bytes bigint;
BEGIN
  IF public.hs_applying() THEN RETURN NULL; END IF;
  WITH hs__src AS MATERIALIZED (
    SELECT jsonb_build_object('store_id', hs__n.store_id, 'stocktake_id', hs__n.stocktake_id, 'line_no', hs__n.line_no) AS hs__pk, CASE WHEN hs__j.hs__m IS NULL THEN hs__j.hs__j0 ELSE hs__j.hs__j0 || (hs__j.hs__m -> 'i') || CASE WHEN hs__j.hs__m -> 's' = '{}'::jsonb THEN '{}'::jsonb ELSE jsonb_build_object(public.hs_fx_key(), hs__j.hs__m -> 's') END END AS hs__row, pg_column_size(hs__j.hs__j0) AS hs__sz
    FROM new_rows hs__n, LATERAL (SELECT to_jsonb(hs__n.*) AS hs__j0, CASE WHEN (SELECT public.hs_fx_has('public.stocktake_line'::regclass)) THEN public.hs_fx_marker(hs__n.*::public.stocktake_line, to_jsonb(hs__n.*)) END AS hs__m) hs__j
  ), hs__ins AS (
    INSERT INTO public.hs_outbox (channel, origin, table_name, op, pk, row_data)
    SELECT 'stocktake', current_setting('hubsync.node_id'), 'public.stocktake_line', 'I', hs__src.hs__pk, hs__src.hs__row
    FROM hs__src
    RETURNING 1
  )
  SELECT (SELECT count(*) FROM hs__ins), (SELECT max(hs__src.hs__sz) FROM hs__src),
         (SELECT coalesce(sum(hs__src.hs__sz), 0) FROM hs__src)
    INTO hs__cnt, hs__max, hs__bytes;
  IF hs__max > 1048576 THEN
    RAISE EXCEPTION 'hubsync: row in % exceeds 1 MiB', 'public.stocktake_line';
  END IF;
  IF hs__cnt > 0 THEN PERFORM public.hs_register('stocktake', hs__cnt, hs__bytes); END IF;
  RETURN NULL;
END $$;

CREATE FUNCTION public.hs_cap_stocktake_line_upd() RETURNS trigger LANGUAGE plpgsql SET jit = off SET standard_conforming_strings = on SET search_path = pg_catalog, public, pg_temp AS $$
DECLARE hs__cnt bigint; hs__max bigint; hs__bytes bigint;
BEGIN
  IF public.hs_applying() THEN RETURN NULL; END IF;
  IF EXISTS (SELECT 1 FROM old_rows hs__o WHERE NOT EXISTS (
               SELECT 1 FROM new_rows hs__n
               WHERE (hs__n.store_id, hs__n.stocktake_id, hs__n.line_no) = (hs__o.store_id, hs__o.stocktake_id, hs__o.line_no))) THEN
    RAISE EXCEPTION 'hubsync: primary key of public.stocktake_line cannot change in statement mode';
  END IF;
  WITH hs__src AS MATERIALIZED (
    SELECT jsonb_build_object('store_id', hs__n.store_id, 'stocktake_id', hs__n.stocktake_id, 'line_no', hs__n.line_no) AS hs__pk, CASE WHEN hs__j.hs__m IS NULL THEN hs__j.hs__j0 ELSE hs__j.hs__j0 || (hs__j.hs__m -> 'i') || CASE WHEN hs__j.hs__m -> 's' = '{}'::jsonb THEN '{}'::jsonb ELSE jsonb_build_object(public.hs_fx_key(), hs__j.hs__m -> 's') END END AS hs__row, pg_column_size(hs__j.hs__j0) AS hs__sz
    FROM new_rows hs__n
    JOIN old_rows hs__o ON (hs__o.store_id, hs__o.stocktake_id, hs__o.line_no) = (hs__n.store_id, hs__n.stocktake_id, hs__n.line_no),
    LATERAL (SELECT to_jsonb(hs__n.*) AS hs__j0, CASE WHEN (SELECT public.hs_fx_has('public.stocktake_line'::regclass)) THEN public.hs_fx_marker(hs__n.*::public.stocktake_line, to_jsonb(hs__n.*)) END AS hs__m) hs__j
    WHERE (hs__j.hs__j0 IS DISTINCT FROM to_jsonb(hs__o.*) OR hs__j.hs__m IS DISTINCT FROM (CASE WHEN (SELECT public.hs_fx_has('public.stocktake_line'::regclass)) THEN public.hs_fx_marker(hs__o.*::public.stocktake_line, to_jsonb(hs__o.*)) END))
  ), hs__ins AS (
    INSERT INTO public.hs_outbox (channel, origin, table_name, op, pk, row_data)
    SELECT 'stocktake', current_setting('hubsync.node_id'), 'public.stocktake_line', 'U', hs__src.hs__pk, hs__src.hs__row
    FROM hs__src
    RETURNING 1
  )
  SELECT (SELECT count(*) FROM hs__ins), (SELECT max(hs__src.hs__sz) FROM hs__src),
         (SELECT coalesce(sum(hs__src.hs__sz), 0) FROM hs__src)
    INTO hs__cnt, hs__max, hs__bytes;
  IF hs__max > 1048576 THEN
    RAISE EXCEPTION 'hubsync: row in % exceeds 1 MiB', 'public.stocktake_line';
  END IF;
  IF hs__cnt > 0 THEN PERFORM public.hs_register('stocktake', hs__cnt, hs__bytes); END IF;
  RETURN NULL;
END $$;
-- hs_cap_stocktake_line_del() is the same shape over old_rows with op 'D'; it applies
-- the same row-size check and the same fidelity merge (rowJSON/payload) to the old rows.

-- PostgreSQL allows transition tables only on single-event triggers, so one trigger per event.
CREATE TRIGGER hs_cap_ins AFTER INSERT ON public.stocktake_line
  REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION public.hs_cap_stocktake_line_ins();
CREATE TRIGGER hs_cap_upd AFTER UPDATE ON public.stocktake_line
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION public.hs_cap_stocktake_line_upd();
CREATE TRIGGER hs_cap_del AFTER DELETE ON public.stocktake_line
  REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION public.hs_cap_stocktake_line_del();
ALTER TABLE public.stocktake_line ENABLE ALWAYS TRIGGER hs_cap_ins;
ALTER TABLE public.stocktake_line ENABLE ALWAYS TRIGGER hs_cap_upd;
ALTER TABLE public.stocktake_line ENABLE ALWAYS TRIGGER hs_cap_del;

-- Both modes: block TRUNCATE outside the loader.
CREATE FUNCTION public.hs_block_truncate() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF NOT public.hs_applying() THEN
    RAISE EXCEPTION 'hubsync: TRUNCATE is not allowed on synced table %', TG_TABLE_NAME;
  END IF;
  RETURN NULL;
END $$;
CREATE TRIGGER hs_no_truncate BEFORE TRUNCATE ON public.stocktake_line
  FOR EACH STATEMENT EXECUTE FUNCTION public.hs_block_truncate();
ALTER TABLE public.stocktake_line ENABLE ALWAYS TRIGGER hs_no_truncate;
```

This is a reference implementation. It must pass the capture tests in section 12 before it is trusted.

### Behaviour that must hold

- Loop prevention: while the applier runs it sets `hubsync.applying = on`; the trigger functions call `hs_applying()`, which honours it only when `current_user` matches `hs_meta.applying_role` recorded by `admin init` (old installs without the key keep the previous fallback and `doctor` warns). The recorded role is compiled into `hs_applying()` itself, a one-line SQL function the planner inlines, so the check reads no table per row; a trigger on `hs_meta` regenerates it whenever `applying_role` changes (migration 00011); migration 00016 pins a safe `search_path` on the SECURITY DEFINER refresh and trigger wrapper and qualifies `public.hs_meta` / `public.hs_applying`; migration 00017 qualifies `pg_catalog.current_setting` and `OPERATOR(pg_catalog.=)` in its generated SQL body so a caller search_path cannot shadow them. The role is deliberately not cached in a session setting, which any client could set. Capture, touch, TRUNCATE-guard and commit-ticket triggers are created `ENABLE ALWAYS` so `session_replication_role = replica` (pg_restore, ETL tools) cannot silence them; the applier still skips capture because its role is the recorded hubsync role. The router never sends a row back to its `origin`; relay rows are written to the hub outbox by the applier itself with the original `origin` (section 8).
- Pick statement mode for tables whose statements regularly touch more than about 50 rows (stocktake lines, adjustments, price loads). Row mode stays the default.
- Row mode and statement mode must produce the same outbox content for the same changes, apart from row order inside one statement. T-CAP-7 checks this.
- Statement mode enforces the same 1 MiB row limit as row mode at write time with the same error text (`hubsync: row in <schema>.<table> exceeds 1 MiB`), and its generated SQL uses only `hs__`-prefixed aliases qualified by those aliases so no user column name can make it fail or capture a scalar.
- Shared capture trigger functions pin `search_path = pg_catalog, pg_temp` and schema-qualify control objects (`public.hs_outbox`, `public.hs_txn`, `public.hs_commit_seq`, `public.hs_applying()`, `public.hs_register(...)` and the fidelity/touch helpers) so a temp table or hostile schema in the application session cannot divert an outbox write, replace the applying check or call another function (migration 00017). Generated statement-mode functions live in `public`, pin `search_path = pg_catalog, public, pg_temp` (pg_catalog first and no caller schema, so rollback to older shared helpers still resolves public while builtins and operators stay protected), qualify those objects and carry `SET standard_conforming_strings = on` next to `SET jit = off`, because their dollar-quoted bodies embed column, table and channel string literals that are parsed on first execution in the writing session; row-mode trigger arguments are parsed at `CREATE TRIGGER` time. `hubsync admin capture install --all` regenerates per-table functions.
- Value fidelity (D-037): `to_jsonb` is not faithful for float `-0`, an XML declaration, a `jsonb[]` element that is JSON null and a scalar `jsonb` column holding the JSON null literal. Capture replaces the first three by their exact text as a JSON string inline in `row_data` (the receiver's column input function rebuilds them) and records scalar jsonb null columns under one extra marker key, `hs_fx_key()`, whose value is `{"<column>": "null"}`; a receiver strips that key and applies it (section 8). `xml[]` is not covered: array output drops the declaration before any cast can see it. The same replacements and marker apply to `DELETE` row_data and to the delete half of a row-mode key-changing update, so a deleted row's image matches its insert/update image. Rolling back below migration 00007 keeps `hs_fx_key()`, `hs_fx_has(regclass)` and `hs_fx_marker(anyelement,jsonb)` as no-op pre-fidelity compatibility stubs (`hs_fx_has` false, `hs_fx_marker` NULL) so statement-mode trigger functions generated by newer releases keep capturing plain `to_jsonb` rows until an old binary's `capture install` regenerates them; re-applying 00007 replaces the stubs with the real helpers.
- Statement mode needs three triggers per table and an immutable primary key. Transition tables are not allowed on individual partitions or with column lists, so partitioned application tables are out of scope (section 1).
- `capture install` drops every capture trigger name (`hs_cap_row`, `hs_cap_ins`, `hs_cap_upd`, `hs_cap_del`) before creating the triggers for the table's current mode, and `capture remove` drops all of them, so changing `hs_table.capture_mode` never leaves both modes' triggers active on the same table. `capture remove` also drops the generated statement-mode functions and touch triggers; if the table is no longer registered in `hs_table` but the relation still exists, it removes whatever capture triggers, generated functions and touch triggers remain as orphans.
- `hubsync.node_id`, `hubsync.max_txn_rows` (default 500,000) and `hubsync.cross_channel` (`reject` by default, or `split`) are set once per database by `hubsync admin init` with `ALTER DATABASE ... SET`. Capture fails closed: until `admin init` has set them, every capturing statement raises. All per-transaction settings use `set_config(..., true)`, so they reset at commit and roll back with a savepoint.
- `hs_outbox_seq` may cache values because `seq` orders rows only inside one transaction; order between transactions comes from commit numbers.
- Deletes store the full old row in `row_data` with the same value fidelity as inserted and updated rows, so route filters and other consumers evaluate them consistently. Generated columns appear in `row_data`; the applier skips them.
- Capture, touch, TRUNCATE-guard and commit-ticket triggers are `ENABLE ALWAYS`, so `session_replication_role = replica` does not silence capture or bypass the guard; `admin capture verify` and `doctor` flag triggers whose `tgenabled` is not `A` and any `session_replication_role != origin` in `pg_db_role_setting` role/database defaults.

### Admin commands

| Command | Behaviour |
| --- | --- |
| `hubsync admin init` | Create control tables and functions, set database-level settings, register the node |
| `hubsync admin capture install --table T` (or `--all`) | Read the table's `hs_table` row (fail if absent; tables are registered by `admin apply`), check the primary key in `pg_index` matches `pk_cols`, drop any capture triggers from either mode, and create the triggers for its `capture_mode`; idempotent. A table with an enabled LWW route also gets the `hs_touch` and `hs_lww_nodelete` triggers; a registered table without one has any stale touch triggers removed. `--all` does this for every `hs_table` row and prints `rewrote capture: <table>` for each table it rewrote |
| `hubsync admin capture verify` | Compare installed triggers, mode and key columns with `hs_table` and the catalog, require `tgenabled = 'A'` on capture/touch triggers, report stale `hs_touch`/`hs_lww_nodelete` triggers on non-LWW or unregistered tables as orphan triggers, and flag `session_replication_role != origin` in role/database defaults (`pg_db_role_setting`); non-zero exit on drift |
| `hubsync admin capture remove --table T` | Drop all capture trigger names (`hs_cap_row`, `hs_cap_ins`, `hs_cap_upd`, `hs_cap_del`), `hs_no_truncate`, the touch triggers and the generated statement-mode functions; any `hs_table` row is left in place. A table no longer registered in `hs_table` is still cleaned up while the relation exists, removing orphan capture objects. An existing table with nothing installed is a successful no-op; a missing relation is an error |

## 5. Ordering and batching

Each capturing transaction receives a commit number at commit time, under a per-node lock, so commit numbers follow true commit order. Batches are runs of whole transactions in commit-number order, per peer and channel. This is the hardest correctness rule in the system; the tests in section 12 (T-ORD) gate every milestone.

### Why simpler cursors fail

- **Sequence cursor.** Transaction T1 inserts outbox row `seq 5` and stays open; T2 inserts `seq 6` and commits. A reader that sends `seq > last_seq` sends 6 and moves past 5, which is never sent once T1 commits.
- **Transaction-id windows** (read only `txid < pg_snapshot_xmin`). T\_a gets xid 100 by writing row Y. T\_b (xid 150) sets row X to 5 and commits. T\_a then sets X to 7 and commits, while T\_c (xid 120) is still open. The first window ends at 120, so it carries T\_a (X = 7); T\_b (X = 5) arrives in a later window and overwrites it. The origin holds 7 and the receiver holds 5.
- **Commit timestamps** are not strictly ordered either and can tie.

The common cause: what matters is the order of commits, and PostgreSQL exposes it cheaply only through logical decoding. The commit ticket recreates it with plain SQL.

### Commit ticket

```sql
CREATE FUNCTION hs_commit_ticket() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  no bigint := nullif(current_setting('hubsync.commit_no', true), '')::bigint;
BEGIN
  IF no IS NULL THEN
    PERFORM pg_advisory_xact_lock(hashtext('hubsync.commit_ticket'));  -- held until this transaction ends
    no := nextval('hs_commit_seq');
    PERFORM set_config('hubsync.commit_no', no::text, true);
  END IF;
  UPDATE hs_txn
     SET commit_no = no,
         row_count = coalesce(nullif(current_setting('hubsync.rows_' || NEW.channel, true), ''), '0')::int,
         byte_count = coalesce(nullif(current_setting('hubsync.bytes_' || NEW.channel, true), ''), '0')::bigint
   WHERE day = NEW.day AND txid = NEW.txid AND channel = NEW.channel;
  RETURN NULL;
END $$;

-- fires once per registered channel, at commit, after the transaction's other work
CREATE CONSTRAINT TRIGGER hs_commit_ticket AFTER INSERT ON hs_txn
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hs_commit_ticket();
```

Why it is correct:

- The lock is taken just before commit and released only after the commit is visible to other sessions (PostgreSQL releases locks after it marks the transaction committed). Two capturing transactions therefore get their numbers in the order they commit.
- If a reader's snapshot sees commit number K, every transaction with a lower number committed before K took the lock, so it is visible too, or it aborted. Aborted numbers are gaps and are harmless.
- Two transactions that write the same row are serialized by the row lock, so the later writer commits later and gets the higher number. Applying transactions in commit-number order, and rows by `seq` inside a transaction, reproduces the origin's final state.
- An open transaction has no number and does not hold back later commits. Long transactions delay only themselves.
- Asynchronous commit is safe: WAL is flushed in order, so a crash loses only a suffix of commit numbers.

Cost: the lock serializes the commit step, including the WAL flush, of transactions that write synced tables. The measured ceiling is 1,340 capturing commits per second on a loaded development host and 2,000 to 3,000 on the GitHub runner, depending on storage flush latency (section 12). A store is far below that. The hub applier commits one transaction per batch, so 10,000 rows/s needs only a few commits per second. Transactions that capture nothing are not affected.

### Cutting a batch: `Next(peer, channel)`

1. If an unacked batch exists for the peer and channel (`ready`, `sent` or `failed`), return it unchanged for resend.
2. Read the cursor `acked_no`. Select the following transactions of the channel in commit-number order, adding up `row_count` and `byte_count` (an estimate: the in-memory `pg_column_size` of the captured row images before the value-fidelity merge, summing old and new images for a key-changing update; it is not the compressed or wire batch size, and statement-mode functions generated before migration 00012 record 0 bytes until `capture install` regenerates them), until the next one would pass the channel's `max_rows` or `max_bytes`. Always take at least one transaction, however large.
3. If none, return nothing. Otherwise insert an `hs_batch` row with `from_no = acked_no` and `to_no` = the last commit number taken.
4. On the hub, if routing leaves the batch with zero rows for this peer, mark it acked without sending it.

```sql
-- step 2: candidate transactions
SELECT commit_no,
       sum(row_count) OVER (ORDER BY commit_no) AS rows_so_far,
       sum(byte_count) OVER (ORDER BY commit_no) AS bytes_so_far
FROM hs_txn
WHERE channel = $1 AND commit_no > $2            -- channel, acked_no
ORDER BY commit_no
LIMIT 10000;

-- batch content, also used for every resend
SELECT t.commit_no, o.seq, o.origin, o.table_name, o.op, o.pk, o.row_data
FROM hs_txn t
JOIN hs_outbox o ON o.day = t.day AND o.txid = t.txid AND o.channel = t.channel
WHERE t.channel = $1 AND t.commit_no > $2 AND t.commit_no <= $3   -- channel, from_no, to_no
  AND /* routing predicate for the peer, section 6 */
ORDER BY t.commit_no, o.seq;
```

The content query is streamed straight to the HTTP response; a batch is never built in memory.

### Ack and resend

- `Ack(batch_id)`, in one transaction: mark the batch `acked` and set the cursor's `acked_no = to_no`. If the cursor is behind purged history for the channel, neither `Next` nor `Ack` cuts or acks an empty batch: the peer is marked `needs_load` and the hub answers `reload_required`.
- Delivery-gap detection uses the per-channel `purge_watermark:<channel>` in `hs_meta` when the `purge_watermark` sentinel exists: any purged transaction for the channel above `acked_no` is a gap. Migration `00015_purge_watermark_seed.sql` seeds the sentinel and a per-channel high-water baseline from existing sender cursors on upgrade when the sentinel is absent and cursors exist: `max(acked_no)` over all cursor rows for the channel (all peer states, including disabled, blocked and abandoned zero cursors, count), capped at the globally oldest retained `commit_no` minus one and at zero. A cursor below it is behind purged history, while the caught-up high cursor is not false-gapped when another channel interleaves lower commit numbers; after an upgrade, a store whose cursor is below the seeded baseline (for example a store behind a caught-up peer, or a stale, disabled, blocked or zero cursor) is therefore marked `needs_load` and reloads its hub-to-store tables on its next hello. Loading sets a new cursor at least the watermark and rewind clamps to oldest retained minus one. A channel with no cursor rows gets no channel key (treated as zero), and fresh databases with no cursors are left unseeded for the first exact purge to record. If every cursor on a channel is itself below purged history there is no higher peer to reveal it, so an all-behind pre-upgrade channel is not detected until a later purge raises the watermark. A binary rollback to a release whose janitor purges without maintaining these keys leaves stale under-reporting watermarks on roll-forward; clear the sentinel and channel keys (falling back to the conservative retained-history check) or reload affected peers before resuming incremental delivery (upgrade runbook).
- Before any sentinel exists (a fresh database before its first purge, or manually deleted metadata), an advanced cursor (`acked_no > 0`) is compared with the channel's oldest retained `commit_no`; another channel retaining a lower `commit_no` does not mask purged history on this channel because commit numbers are shared across channels. A cursor still at zero or absent uses the global oldest retained `commit_no` instead, and a fresh channel with no cursor row is not a gap. This fallback is heuristic only when the sentinel was deleted after purges: the seeded/recorded watermark path is exact.
- Committed transactions never change, so resending re-runs the content query over the stored `(from_no, to_no]` and returns the same rows. A route change between attempts is safe because the receiver deduplicates by `batch_id`.
- A batch that fails more than `max_attempts` (default 10) moves to `failed` and the peer to `blocked` for that channel. The sender does not resend it or change its status back to `sent` (the hub's pull answers `204`, the agent's push returns `blocked`) until an operator resolves it with `hubsync admin batch retry|skip` (section 8); `retry` resets attempts and makes it ready again.
- One unacked batch per peer and channel (stop-and-wait), enforced by the unique partial index on `hs_batch`. Different channels run in parallel.

### Go interface

```go
type Cutter interface {
    Next(ctx context.Context, peer, channel string) (*Batch, error)  // nil, nil = nothing to send
    Stream(ctx context.Context, b *Batch, w RowWriter) (int, error)  // deterministic content
    MarkSent(ctx context.Context, id uuid.UUID) error
    Ack(ctx context.Context, id uuid.UUID) error
    Fail(ctx context.Context, id uuid.UUID, cause error) error
}
```

### Purge

The janitor drops whole daily partitions of `hs_outbox` and `hs_txn`, never deleting row by row. It drops day D when all of these hold:

- D is at least one full day in the past (UTC).
- No open transaction started before the end of D (`min(xact_start)` in `pg_stat_activity`), because such a transaction still writes into D.
- Every `hs_txn` row in D has `commit_no` at or below the minimum `acked_no` of the cursor-holding store peers for its channel (`active` store nodes, plus `disabled` and `blocked` store nodes still online within `max_outbox_age`; nodes in `needs_load` or `loading` are covered by a load).
- The janitor role can see other roles' transactions in `pg_stat_activity` (superuser or `pg_read_all_stats`) whenever other users' backends are present; otherwise it fails closed with reason `pg_stat_activity_incomplete`.

It detaches each partition with `ALTER TABLE ... DETACH PARTITION` (not `CONCURRENTLY`, which PostgreSQL forbids while a DEFAULT partition exists) under `SET LOCAL lock_timeout = '2s'`, retrying on the next run, then drops it. The safety checks are re-run inside the detach/drop transaction after taking the parent locks. An `active` or `loading` peer offline longer than `max_outbox_age` (default 7 days) is set to `needs_load` and leaves the minimum. A `disabled` or `blocked` peer keeps its admin-set status and also leaves the minimum by the same age cutoff (`COALESCE(last_seen, created_at) < now - max_outbox_age`) without being silently unblocked or resumed, so one dead spoke cannot grow the outbox without bound; a later unblock or resume whose cursor is behind purged history is caught by the delivery-gap check and must run an initial load (sections 5 and 9).

### Operational caveats

- Long or idle transactions no longer delay sync, but they block partition drops. Keep `idle_in_transaction_session_timeout` (suggested 60 s) on application roles.
- Applications must not run `SET CONSTRAINTS ALL IMMEDIATE` in capturing transactions; it fires the commit ticket early and holds the ticket lock for the rest of the transaction.
- Prepared (two-phase) transactions are not supported on synced databases: the commit ticket would hold the lock from `PREPARE` until `COMMIT PREPARED` and stall every capturing commit. `hubsync doctor` warns when `max_prepared_transactions > 0` or `pg_prepared_xacts` is non-empty.

## 6. Channels and routing

Channels decide order and priority; routes decide destinations. Every synced table belongs to exactly one channel, and order is guaranteed only inside a channel. A row is sent to target node `T` when an enabled route matches its table, the row's `origin` differs from `T`, and the route's filter passes. Channels, tables and routes are declared in one sync config file (`sync.yaml`, kept in git) and written to the hub database with `hubsync admin apply`; the hub database is the runtime source of truth and distributes them to agents.

### Channels

| Channel | Example tables | Priority | Direction | Reserved hub workers |
| --- | --- | --- | --- | --- |
| `catalog` | `product`, `price` | 10 | hub to store | 2 |
| `trading` | `sale`, `sale_line`, `payment`, `stock_movement` | 20 | store to hub | 8 |
| `shared` | `customer` | 30 | both ways, last-write-wins | 1 |
| `stocktake` | `stocktake`, `stocktake_line`, `stock_adjustment` | 90 | store to hub | 0 |

- Foreign keys between synced tables stay inside one channel (checked by `hubsync admin plan`).
- By default one transaction may write only one channel (`hubsync.cross_channel = reject`), so the receiver applies each business transaction whole. With `split`, each channel's part of a transaction is delivered separately and cross-channel atomicity is lost; use it only for channels with no business link.
- Agents push channels in priority order every cycle and run up to `max_parallel_channels` (default 2) channel streams at once. The hub serves `/pull` in priority order and keeps `reserved_workers` apply workers for each channel, so a stocktake backlog can never take the workers that `trading` needs.

### Route semantics

- A route is `(table_name, from_group, to_group, filter_expr, lww)`. `from_group` is the group of the row's `origin` node; `to_group` is the group of the target.
- `filter_expr` is a SQL boolean expression over `o.row_data`, `o.pk`, `o.op` and the bound parameter `:target` (the target node id). Example: `o.row_data->>'store_id' = :target`. `o.row_data` and `o.pk` are JSON objects whose keys are the exact catalog column names, so a wrong-case key matches no row; `admin plan` rejects a filter that references a key not present as an exact column name (`filter_unknown_column`), including keys read through parentheses or casts around `o.row_data`/`o.pk`. The per-table filter `EXPLAIN` substitutes the quoted table identifier and the filter in one pass, so a legal table name containing placeholder-like text such as `{{filter}}` is kept verbatim, and it binds its `plan-check` argument only when the filter references `:target`, so a filter without `:target` still reaches the seq-scan check instead of failing argument binding. Both filter `EXPLAIN` transactions pin `standard_conforming_strings = on` before running, so a legal filter literal containing a backslash is validated as written under a role or database default of off.
- Filter columns must be immutable after insert (section 3), because an update that moves a row between targets is not detected.
- The hub is the only node that evaluates filters for hub to store traffic. A spoke pushes every row of a table that has a route from its group to `hub`.
- The hub enforces that rule on every pushed batch and never trusts the agent: it applies and relays a pushed row only when an enabled route sends its table from the pushing node's group to `hub`. Any other row (a table with no such route, including a table routed only `hub to store`) is skipped, not applied, not relayed and not failed; the batch is still acknowledged and the skip is counted in `hubsync_rows_skipped_total{channel,table,reason}`. The hub also writes an `hs_meta` record `push_skipped:<node_id>` (push_error-style JSON, no row data) so the console shows the node pushing unrouted rows, and logs a rate-limited WARN per node and table plus an ERROR-level hourly summary.
- A `store to store` route makes the hub relay: the hub applier copies those rows into the hub outbox with their original origin (section 8), and the router sends them to every other store. For a losing LWW row (`local_won`) the hub instead relays its winning row with origin = the hub node id so the sender converges; ordinary rows never go back to their origin.
- Filters are written by trusted administrators. `hubsync admin plan` rejects `;`, `--`, `/*` and any expression that fails `EXPLAIN` against the generated query, but it is not a sandbox.
- In the sync config a route lists `tables` and explicit `flows` (`store->hub`, `hub->store`, `store->store`); each table x flow becomes one `hs_route` row. `store->store` means hub relay and requires `store->hub`. Filters are allowed only on flows into stores.
- When one table has both a `hub->store` route and a `store->store` route, their filters must be identical after normalization (unquoted words case-folded and formatting whitespace outside string literals ignored, literal contents exact); config validation (`syncconf.Parse`) and `admin plan`/`apply` reject the file naming the table and both routes otherwise. A store initial load has no row origin to choose between the two filters (section 9), so differing filters would over-deliver rows or include rows a route's filter excludes.

### Example routes

| Table | From to | Filter | Class |
| --- | --- | --- | --- |
| `public.product` | hub to store | none | HQ-owned catalog |
| `public.price` | hub to store | `o.row_data->>'store_id' = :target` | HQ-owned, per store |
| `public.sale`, `public.sale_line` | store to hub | none | Spoke-owned |
| `public.stocktake_line` | store to hub | none | Spoke-owned, bulk |
| `public.customer` | store to hub, store to store, hub to store | none, `lww = true` | Shared |

### Generated routing predicate

The hub builds one predicate per channel and target group from the enabled routes and caches it by `config_version`. It is added to the batch content query of section 5:

```sql
SELECT t.commit_no, o.seq, o.origin, o.table_name, o.op, o.pk, o.row_data
FROM hs_txn t
JOIN hs_outbox o ON o.day = t.day AND o.txid = t.txid AND o.channel = t.channel
JOIN hs_node og ON og.node_id = o.origin
WHERE t.channel = 'catalog' AND t.commit_no > $from_no AND t.commit_no <= $to_no
  AND o.origin <> $target
  AND (
       (o.table_name = 'public.product' AND og.node_group = 'hub')
    OR (o.table_name = 'public.price'   AND og.node_group = 'hub'
        AND (o.row_data->>'store_id' = $target))
  )
ORDER BY t.commit_no, o.seq;
```

The outbox cutter's batch cut, count/content read and ack transactions, and the console spoke-detail first-row lookup, pin `standard_conforming_strings = on` as their first statement, so the generated predicate's table and group literals and route-filter string literals keep backslashes literal regardless of the hub role or database default.

On an agent the predicate is simpler: every row of the channel whose table has a route from the agent's group to `hub`.

### Sync config

The sync config is one YAML file, kept in git and applied to the hub with `hubsync admin plan -f sync.yaml` (validate and show the diff) and `hubsync admin apply -f sync.yaml` (write everything in one transaction). Unknown fields are rejected. A route lists `tables` and explicit `flows`; the `from`/`to` list shorthand is not accepted because it is ambiguous.

```yaml
version: 1
channels:
  catalog:   { priority: 10, reserved_workers: 2 }
  trading:   { priority: 20, reserved_workers: 8 }
  shared:    { priority: 30, reserved_workers: 1 }
  stocktake: { priority: 90, max_rows: 50000 }
tables:
  public.product:        { channel: catalog }
  public.sale:           { channel: trading }
  public.customer:       { channel: shared }
  public.stocktake_line: { channel: stocktake, capture: statement }
routes:
  - tables: [public.product]
    flows: [hub->store]
  - tables: [public.sale]
    flows: [store->hub]
  - tables: [public.customer]
    flows: [store->hub, hub->store, store->store]
    lww: true
```

A table may also set `owner_key: <column>` to require each pushed row's value in that column to equal the pushing node's `hs_node.owner_id` (spec section 8); `admin plan` validates the column exists, is NOT NULL and is part of the primary key. Apply is declarative: an object absent from the file is removed. `plan` classifies each change:

| Change | Risk |
| --- | --- |
| Channel add, table add, route add with flows into the hub only, channel priority and size changes | none |
| Route add or enable that targets stores; route filter change; route remove or disable; route `lww` change | confirm (`--confirm`) |
| Table capture mode change; table remove; channel disable | confirm |
| Table channel change | blocked (the drained channel-move procedure is not implemented); `apply` refuses it even with `--confirm` |
| Channel remove | blocked while a table in the desired file uses it, or while the hub has an undelivered backlog for it (an open `hs_batch` or a committed `hs_txn` not yet acked by every counted store peer); otherwise confirm |

`apply` refuses to run while any `blocked` change is present, even with `--confirm`. `plan` prints the `admin backfill` command for every route that needs one. For a channel remove, the hub backlog check reads the hub's sender-side `hs_batch` and `hs_txn`/`hs_cursor` rows for the channel: any open batch (`ready`, `sent`, `failed`) for a counted store peer blocks, as does any committed `hs_txn` above the `acked_no` of a store peer that still holds the purge floor (active stores, plus `disabled`/`blocked` stores seen within `max_outbox_age`; `needs_load`/`loading` stores take a load snapshot). Rows already acked by every counted peer do not block even while retained history has not been purged. The check covers the hub's sending side only: a `store->hub` backlog lives in the spoke's own outbox and is not visible to `admin plan`, so drain and verify spokes before removing a channel that carries store-to-hub routes. Agents only pull channels whose `hs_channel.enabled` is true (`sql/agent_channels.sql`): drain and remove a channel while it is still enabled; if you disable it first, agents stop pulling it, the hub backlog cannot drain, and the channel remove stays blocked until it is re-enabled and drained.

### Configuration distribution

- The hub keeps channels, tables, routes and nodes in `hs_channel`, `hs_table`, `hs_route` and `hs_node`. `hubsync admin apply` writes the changes in one transaction and bumps `hs_meta.config_version` by one when anything changed; a no-op apply leaves it unchanged. Node registration does not bump it.
- Agents send their known `config_version` in `/v1/hello` and fetch `/v1/config` when it is behind. Agents apply `hs_table` changes and enabled LWW route changes by installing or removing capture and touch triggers through the same code as `admin capture install`.
- A route added or enabled applies to transactions that commit from then on. Existing rows are not sent unless an operator runs `hubsync admin backfill --table T --node N` (section 9). `admin plan` flags it and `admin apply` requires `--confirm`.
- A disabled route stops sending immediately; rows already in the outbox for it are skipped, not queued.
- Moving a table to another channel is refused: `admin plan` classifies it as `blocked` and `admin apply` refuses it even with `--confirm`, because the drained channel-move procedure (pause capture for the table, wait until both channels are fully acked by every active peer, then switch) is not implemented. Do not edit `hs_table` by hand.

### Ownership enforcement

Ownership is enforced by database privileges, not by convention. On spokes the application role has no write privilege on hub-owned tables; on the hub it has none on spoke-owned tables. Only the `hubsync` role writes them. `hubsync admin ownership check` lists tables where a route and the privileges disagree; `hubsync admin plan` runs the same hub checks and reports them as warnings.

The hub also enforces ownership on every `/v1/push`, never trusting the agent:

- Every pushed row's `origin` must equal the authenticated pushing node id. A row claiming another node (even one that exists) or an unknown node rejects the whole batch with a `bad_batch` wire error, no partial apply, counted in `hubsync_rows_rejected_total{channel,reason="origin_mismatch"}` and recorded in `push_error:<node_id>`.
- A table may declare `owner_key: <column>` in `sync.yaml`, stored as `hs_table.owner_key`. The column must exist, be NOT NULL and be part of the primary key (`admin plan` rejects otherwise; the sync config carries `owner_key` through `hs_table`, plan, diff and `/v1/config`). A pushed row's `owner_key` value in both `row_data` and `pk` must equal the pushing node's `hs_node.owner_id` (default `node_id`); a mismatch rejects the whole batch the same way, with `reason="owner_violation"`, and is recorded in `push_error:<node_id>`.

Relayed rows pulled by a spoke legitimately carry other origins; these push checks apply only to `/v1/push`.

## 7. Transport protocol

The agent is always the HTTP client. All endpoints are under `/v1`, served over TLS 1.2 or newer with HTTP/2 allowed. Batch bodies are newline-delimited JSON (NDJSON), compressed with zstd (`Content-Encoding: zstd`) or gzip as a fallback, and always streamed: neither side holds a whole batch in memory.

### Authentication

- Each node has a random 256-bit API token. The hub stores only its SHA-256 (`hs_node.token_hash`).
- Requests carry `Authorization: Bearer <token>` and `X-Node-Id: <node_id>`. The hub rejects a token used with another node id.
- Failed authentications are charged to a per-IP and a per-(IP, node id) token bucket after token verification fails. Checking both buckets and consuming one token from each is one atomic step, so a concurrent burst of wrong-token requests cannot all pass the check before any failure is recorded; a valid current or grace token never consults the buckets.
- Optional agent mTLS: with `hub.tls_client_ca_file` set, the hub also requires a client certificate whose CN, DNS SAN or URI SAN equals the node id (`docs/runbooks/tls.md`). The bearer token is required either way.
- `hubsync admin node token rotate --node N` issues a new token; the old one stays valid for `token_grace` (default 24 h). `--token-file PATH` preflights the destination before committing the new hash and writes the plaintext with mode `0400` (atomic sibling replacement, keeping symlinks and existing owner/group).

### Endpoints

| Method and path | Caller | Purpose |
| --- | --- | --- |
| `POST /v1/hello` | agent | Heartbeat and handshake. Sends `schema_version`, `config_version`, agent version, clock, per-channel outbox lag, and an optional `telemetry` object of agent gauges (D-027). Returns server time, current `config_version`, node status, per-channel `retry_after_s` hints, and directives such as `reload_required` and (while loading with an operator override) `skip_outbox_drain`; unknown directives are ignored by older agents. The skip-drain override is read in a statement after the node UPDATE, and an `active` node hello clears any stale `reload_skip_outbox_drain:<node>` key |
| `GET /v1/config?since=N` | agent | Channels, tables, routes and settings; `304` when unchanged |
| `POST /v1/push?channel=C` | agent | Send one batch of channel C to the hub (header line plus row lines). Accepted for `active`, `needs_load` and `loading` nodes; `blocked`/`disabled` get `403 node_blocked` |
| `GET /v1/pull?channel=C` | agent | Receive the next batch of channel C for this node, or `204` when nothing is pending. Without `channel`, the hub picks the highest-priority channel with pending data. Rejected with `409 reload_required` for `needs_load`/`loading` nodes |
| `POST /v1/ack` | agent | Report the outcome of a pulled batch: `{"batch_id", "result": "applied", "duplicate" or "failed", "error"?}`. `error` is allowed only with `failed` (truncated to 500 characters, never row data). `failed` makes the hub count an attempt on the batch (section 8); the reply is `{"result":"failed"}`, or `{"result":"blocked"}` once attempts exceed `max_attempts` |
| `POST /v1/load/begin` | agent | Start an initial load: the hub sets the node `loading`, holds a `REPEATABLE READ` transaction that exports a snapshot, reads `K` per channel that has a matching route into the node's group in it (`hub->store`; for a store also `store->store`), and returns `{"load_id","snapshot","channels":{"catalog":K},"tables":[{"table","filter"}]}`. A load not finished within `load_ttl` (default 30 min) is released. At most `max_concurrent_loads` (default 2) run at once; more get `429 channel_busy` |
| `GET /v1/load/{table}?snapshot=ID` | agent | Stream a table for initial load (section 9); also needs the `X-Load-Id` header from `begin` |
| `POST /v1/load/finish` | agent | `{"load_id"}`: verifies the node is still `loading` (rejecting with `403 node_blocked` if `disabled`/`blocked` or `409 reload_required` if `needs_load` and releasing the snapshot), retires any open `hs_batch` rows for the node, deletes any `reload_skip_outbox_drain:<node>` override, sets `hs_cursor.acked_no = K` per channel, sets the node `active` and releases the snapshot. Idempotent for one minute |
| `GET /healthz`, `GET /readyz` | probes | Liveness and readiness (hub: database reachable) |
| `GET /metrics` | monitoring | Prometheus metrics, on the admin listener only |

### Hello telemetry (D-027)

`POST /v1/hello` accepts an optional top-level `telemetry` object of agent gauges. Old agents omit it. The hub decodes `/v1/hello` strictly, so an old hub rejects the unknown `telemetry` field: rollout order is hub first, then agents (also the schema-migration rule). The hub stores the latest report per node in `hs_meta` key `telemetry:<node_id>` as JSON with the hub's receive time added as `at` (RFC 3339 UTC), overwritten on every hello. There is no history, no new table and no migration. Telemetry over 4 KiB, malformed, negative, out of sane bounds, or with an unknown `compression` is ignored and logged at debug; it never fails the hello and does not overwrite the stored report. Top-level unknown fields are still rejected, but fields inside `telemetry` are decoded leniently so a newer agent's extra gauges do not break an older hub.

The hub also exposes `hubsync_peer_reported_lag_seconds{peer,channel}` from the stored per-channel `lag` object (oldest age in seconds for active store peers; spec section 10), which covers store-to-hub channels such as `trading` and `stocktake` that have no hub outbox traffic.

All numeric fields are optional and absent means unknown: `uptime_s` (agent process uptime), `disk_free_bytes` and `disk_total_bytes` (filesystem holding the Postgres data directory, only when the agent config sets `data_dir`), `db_bytes` (`pg_database_size(current_database())`), `outbox_rows` (estimated rows in the local `hs_outbox` partitions), `outbox_oldest_age_s` (age of the oldest retained `hs_txn`), `capture_mean_ms` (mean time per call of the capture functions since PostgreSQL last reset the function statistics, from `pg_stat_user_functions` when `track_functions` is `pl` or `all`; absent otherwise, no percentiles and no write-path instrumentation), `memory_bytes` (Go runtime `Sys`), `goroutines`, `oldest_open_txn_age_s` (oldest non-idle transaction in `pg_stat_activity` for this database), `compression` (`zstd` or `gzip`), `rtt_ms` (EWMA of the agent's previous hello round trip), `retries` and `timeouts` (failed and timed-out hub requests since process start), `sent_today_rows` and `received_today_rows` (rows pushed and applied since 00:00 UTC, kept in memory and reset at midnight UTC), `backlog_rows` and `backlog_txns` (local `hs_txn` rows above `hs_cursor.acked_no` for peer `hub`). The per-channel `lag` object (existing `pending_txns`, `oldest_age_s`) is now filled from the local `hs_txn` and `hs_cursor` rows.

D-037 adds agent-side call measurements over a 5 minute rolling window: `push_mean_ms`, `pull_mean_ms` and `apply_mean_ms` (mean of successful `/v1/push` and `/v1/pull` round trips up to the response headers, and of applied pulled batches; absent when the window holds no sample), `attempts_total` and `retries_total` (hub requests since process start and those that ended in a transport error, timeout, 429 or 5xx, so their ratio is the retry rate shown on the spoke detail and in the console Performance network table, clamped to 0..1 and null until both counters are reported with `attempts_total` above zero), and `paced_seconds` (seconds the hub imposed with `429 channel_busy` `Retry-After` in the window; the console groups paced spokes with behind in the Spokes filter/counts, Overview banner/tiles/worst-behind and in-memory behind history). These optional fields are dropped individually when negative, non-finite or out of bounds, logged at debug; the rest of the report is kept. The hub also stores `clock_offset_ms` (the agent's `clock` minus the hub's receive time in whole milliseconds, only when within 366 days; never taken from the agent's report). D-037 item 4: when a `/v1/push` is rejected with `apply_failed`, `too_large` or `bad_batch`, the hub writes `hs_meta` key `push_error:<node_id>` as JSON `{"at","code","message","channel"}` (message sanitised, no row data, at most 500 characters) and deletes the key on the next successful push from that node; the console and `hubsync status` show the node as failing with the stored message until then.

### Batch wire format

The first line is the header. Each following line is one outbox row, ordered by commit number and then `seq`. Rows of one transaction are contiguous.

```json
{"batch_id":"0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f","node":"store-017","channel":"trading","schema_version":15,"from_no":88120,"to_no":88121,"txn_count":1,"row_count":2}
{"c":88121,"seq":4802,"origin":"store-017","t":"public.sale","op":"I","pk":{"site_id":17,"sale_id":9001},"row":{"site_id":17,"sale_id":9001,"total":"125000.00","paid_at":"2026-12-16T02:11:09Z"}}
{"c":88121,"seq":4803,"origin":"store-017","t":"public.sale_line","op":"I","pk":{"site_id":17,"sale_id":9001,"line_no":1},"row":{"site_id":17,"sale_id":9001,"line_no":1,"item_id":5521,"qty":"2"}}
```

- `row_count` and `txn_count` in the header count the rows and transactions in this body, after routing. The sender counts them over the same content query inside the same `REPEATABLE READ` transaction as the stream. The receiver verifies `row_count` and that every `c` lies in `(from_no, to_no]`; a mismatch is a `400` and nothing is applied.
- Rows go straight from the decoder into `COPY` on the receiver (section 8). Values stay JSON text end to end: never decode numbers into `float64`.
- When a captured row has a scalar jsonb column holding the JSON null literal, its `row` object carries one extra top-level key, `hs_fx_key()` (migration 00007: `hubsync.row_text.v1.` plus 52 underscores), mapping those columns to `"null"`. This applies to `DELETE` rows as well as `I`/`U` rows. The key is not a column: receivers strip it before validating columns and apply it (section 8), and rows without it are unchanged. An old receiver rejects such a row with `schema_mismatch` and holds the batch, so the hub is upgraded before spokes (section 10); batches from an old agent carry no marker and apply to a new hub unchanged.
- Batch ids are UUIDv7 generated by the sender.

### Error envelope and behaviour

Errors are `{"error": {"code": "...", "message": "...", "retry_after_s": 30}}`.

| HTTP | `code` | Meaning | Agent behaviour |
| --- | --- | --- | --- |
| 400 | `bad_batch` | Malformed body, count or range mismatch | Mark batch `failed`, alert; do not retry blindly |
| 401 | `unauthorized` | Bad token or node id | Back off 5 min, log loudly |
| 403 | `node_blocked` | Node disabled or blocked (rejected `/hello` does not update `last_seen` or `schema_version`) | Stop syncing, keep retrying `/hello` every 5 min |
| 409 | `schema_mismatch` | Payload has a column the receiver lacks | Hold the batch, retry after `retry_after_s`; never drop columns |
| 409 | `reload_required` | Pull or load rejected because the node is `needs_load` or `loading` (push is still accepted so the loader can drain local writes) | Start the load flow |
| 413 | `too_large` | Compressed body over `hub.max_compressed_body`, decompressed body over `hub.max_uncompressed_body` (default 1 GiB), or decompression ratio over `hub.max_decompression_ratio` | Cannot happen within `max_txn_rows`; alert |
| 422 | `apply_failed` | Apply failed after the in-transaction fallback | Count an attempt; at `max_attempts` mark `failed` |
| 429 | `channel_busy` | Hub admission control for this channel (that store's own unacked hub-outbox rows over `channel_backlog_limit`, or apply workers busy), a full request-class pool (including `/hello` and `/config`), or failed-auth rate limiting. The backlog gate counts every committed `hs_txn` of the channel above that store's cursor, including transactions relayed by the hub from rows that store itself originated; a stuck or blocked pull on the channel cannot drain it, so that store's pushes on the channel are rejected too. | Wait `retry_after_s` (the agent adds reconnect jitter), keep other channels running; data waits safely in the spoke outbox |
| 503 | `unavailable` | Hub overloaded or draining | Back off with jitter |

### Agent cycle

1. `hello`, then `config` if `config_version` moved.
2. For each channel in priority order, up to `max_parallel_channels` at once: push loop (`Next(hub, channel)`, send, on `200` ack locally, repeat until empty), then pull loop (`GET /pull?channel=`, apply, `POST /ack`, repeat until `204`).
3. Sleep `poll_interval` (default 5 s), or start again immediately if the last cycle moved data.

Retry policy: exponential backoff from 1 s to 5 min with full jitter, per channel, reset after any success. HTTP timeouts: 10 s connect, 60 s idle read, no overall limit on streamed batch bodies. The wait for the hub's response header on `/push` is 10 minutes, because the hub replies only after it has applied the batch: a 130,000-row stocktake batch queued behind other spokes at 10,000 rows/s shared across 16 workers can legitimately take several minutes.

### Hub-side pull semantics

`GET /pull` calls `Next(node, channel)` on the hub cursor. If an unacked batch exists it is returned again unchanged, so a lost response or a crashed agent is harmless. `POST /ack` calls `Ack`. A second `GET /pull` for the same node and channel while a batch is unacked returns that same batch.

## 8. Apply and conflicts

The applier turns one received batch into one local transaction, using set-based statements wherever that gives the same final state as replaying every row. Applying the same batch twice has the same effect as applying it once.

### Apply transaction

```sql
-- once per pooled connection (pgx AfterConnect):
CREATE TEMP TABLE IF NOT EXISTS hs_stage (
  commit_no bigint, seq bigint, origin text, table_name text,
  op char(1), pk jsonb, row_data jsonb
) ON COMMIT DELETE ROWS;

-- per batch:
BEGIN;
SELECT set_config('hubsync.applying', 'on', true);
SET CONSTRAINTS ALL DEFERRED;
INSERT INTO hs_applied_batch(peer, batch_id) VALUES ($peer, $batch_id)
  ON CONFLICT DO NOTHING;      -- 0 rows = duplicate: ROLLBACK, reply 'duplicate'
COPY hs_stage FROM STDIN;      -- streamed from the request body
ANALYZE hs_stage;              -- only when the batch has over 10,000 rows
-- 1. deletes, per table, children before parents
-- 2. upserts, per table, parents before children
-- 3. relay rows into hs_outbox, then hs_register (hub only)
COMMIT;
```

- The `hs_applied_batch` insert and the data changes commit together, so a crash between commit and ack is safe: the retry finds the batch id and replies `duplicate`.
- Deletes run before upserts, children before parents, so `ON DELETE CASCADE` only reaches rows the batch also deletes. Foreign keys are checked at commit, against the final state.
- The applier role gets `work_mem = 64MB` so collapsing a 30,000-row batch stays in memory.

### Hub-side validation on push

On the hub, before any apply step, every pushed batch is validated in the same transaction:

- Every staged row's `origin` must equal the authenticated peer. Mismatches reject the whole batch with `bad_batch`, are counted in `hubsync_rows_rejected_total{channel,reason="origin_mismatch"}`, and are recorded in `push_error:<node_id>`.
- For tables with `hs_table.owner_key`, every staged row's value in that column must equal the pushing node's `hs_node.owner_id` (default `node_id`). Mismatches reject the whole batch with `bad_batch`, count in `hubsync_rows_rejected_total{channel,reason="owner_violation"}` and are recorded in `push_error:<node_id>`.
- Unrouted rows are then skipped as described in section 6; the batch is acknowledged and a `push_skipped:<node_id>` record is written for the console.

A rejected batch leaves no staged changes and no `hs_applied_batch` row. The pull path on a spoke applies relayed rows with other origins unchanged; these checks run only on the hub's push path.

### Fast path: collapse, then apply set-based

For each table, only the last change per primary key matters (latest commit number, then latest `seq`). Replaying every change in order and applying only the last one per key give the same final row values.

```sql
-- example: public.stocktake_line, key (store_id, stocktake_id, line_no)
WITH last AS (
  SELECT DISTINCT ON (pk) op, row_data
  FROM hs_stage
  WHERE table_name = 'public.stocktake_line'
  ORDER BY pk, commit_no DESC, seq DESC
)
INSERT INTO public.stocktake_line (store_id, stocktake_id, line_no, item_id, counted_qty, counted_at)
SELECT r.store_id, r.stocktake_id, r.line_no, r.item_id, r.counted_qty, r.counted_at
FROM last l, jsonb_populate_record(NULL::public.stocktake_line, l.row_data) r
WHERE l.op <> 'D'
ON CONFLICT (store_id, stocktake_id, line_no) DO UPDATE
  SET item_id = EXCLUDED.item_id, counted_qty = EXCLUDED.counted_qty, counted_at = EXCLUDED.counted_at;
-- the delete step uses the same CTE with l.op = 'D' and DELETE ... USING
```

`hs_stage.pk` is jsonb, so `DISTINCT ON (pk)` compares the key's text. That is one key per value for most types, but not for a primary-key column whose text differs between sessions or nodes: `timestamp`, `timestamptz`, `float4`, `float8`, `money` and `json`, also behind a domain (the same list as the `pk_type_not_canonical` warning, D-035). The same `timestamptz` instant can arrive as `...T00:00:00+00:00` and as `...T01:00:00+01:00`. For a table with such a key column the collapse groups by the decoded key columns instead: `DISTINCT ON (k.col, ...)` over `LATERAL jsonb_populate_record(NULL::<table>, s.pk) k`, in the fast upsert, the LWW upsert and conflict log, and both relay statements that collapse per key. Tables with any other key keep grouping by `pk`, which costs nothing extra. The delete step already compares decoded values. The sequential path always compared decoded values, so both paths agree on spelled-differently keys.

For value fidelity the applier treats `hs_fx_key()` as a known but non-writable key of `row_data`, excludes it from the column key set, and passes each column through `hs_fx_col(value, row_data, column)` when building the upsert; that returns the populated value normally and the marker's jsonb value for a marked scalar jsonb column (the JSON null literal) on the fast path, the sequential path and LWW tables alike. On a DELETE row, `row_data` is used by route filters, origin checks and relay, not by the upsert, so a marker key there is accepted and skipped; deletes match rows by `pk`. Batches without the marker key apply unchanged. Primary keys are decoded the same way from `pk`: primary-key columns are `NOT NULL`, so a JSON null in `pk` for a `jsonb` key column is the JSON null literal rather than SQL NULL (deletes, the LWW conflict-log and relay key joins, `admin conflicts accept` and `admin lww purge-tombstones` all match it as that value). The apply transaction pins `standard_conforming_strings = on`, as do the admin conflict-accept, backfill, purge-tombstones, capture-install/remove and plan filter-EXPLAIN transactions, the outbox cutter's batch cut, count/content read and ack transactions, and the console spoke-detail batch lookup, so generated column-name and routing-predicate string literals keep backslashes literal regardless of session, role or database defaults. Generated statement-mode capture functions carry `SET standard_conforming_strings = on` themselves because their dollar-quoted bodies are parsed on first execution in the writing session; row-mode trigger arguments are parsed at `CREATE TRIGGER` time.

The column list is cached per table from `pg_attribute`, excluding generated and dropped columns, and intersected with the keys present in the incoming rows, so omitted columns take their defaults. `GENERATED ALWAYS AS IDENTITY` columns are not excluded: the origin's value is data, so an `INSERT` that lists one uses `OVERRIDING SYSTEM VALUE` on both paths, and an existing row keeps its local identity value on conflict. `GENERATED ALWAYS AS (expr) STORED` columns stay excluded. If an incoming row has a key that is not a local column, the whole batch is rejected with `schema_mismatch` (409); a column is never dropped silently.

### Sequential path

Rows are applied one statement per row, in commit-number and `seq` order, exactly as the origin wrote them. The applier uses it:

- always for tables with a unique constraint, a unique index (including a partial unique index) or an exclusion constraint besides the primary key, because the order of intermediate states can matter there (for example two rows swapping a unique code);
- for the whole batch, once, when the fast path raises `unique_violation` or `exclusion_violation`: roll back, then retry the batch on the sequential path in a new transaction.

If any table in a batch needs the sequential path, the whole batch (all tables) is applied sequentially in commit order. Mixing the paths is not allowed: a sequential parent's replayed `DELETE` could cascade away rows that a fast child table wrote for a later transaction.

T-APPLY-6 checks that both paths produce identical tables for random change sequences.

### Relay

On the hub, after the data steps, the applier copies the relay rows of relay tables (tables with a `store to store` route) into `hs_outbox` with their original `origin`, then calls `hs_register(channel, n, bytes)` with the inserted rows' summed `pg_column_size(row_data)`. Non-LWW relay tables normally relay one collapsed row per key (the last change). A non-LWW relay table with a secondary unique constraint, unique index or exclusion constraint is applied sequentially because intermediate states can matter (for example a unique-value swap), so it relays every staged row in commit-number and `seq` order; the receiving store also takes the sequential path and replays those states. The hub transaction takes the hub's commit ticket, so relayed changes reach other stores in hub commit order. On an LWW table, a row that took effect keeps its origin; when the incoming row loses at the hub (`local_won`) the hub relays its post-apply winning row with `origin = hub` so the sender receives it and converges. Ordinary relayed rows still never go back to their origin. The relayed LWW `row_data` has the same value fidelity as a captured row (`hs_fx_merge(row, to_jsonb(row))`, section 4): float `-0`, a JSON null in a `jsonb` column and an XML declaration reach the other stores. The test for "the incoming row took effect" compares plain `to_jsonb` on both sides, so for two rows with an equal version it cannot tell those values apart; it decides only the origin a row is relayed under, never its contents.

### Conflict policy by table class

| Class | Who writes | Mechanism |
| --- | --- | --- |
| Spoke-owned | One spoke per row (key contains `site_id`) | None needed; the hub never edits these rows |
| HQ-owned | Hub only | None needed; spokes hold read-only privileges |
| Shared (`lww = true`) | Anyone | Last-write-wins on `(updated_at, updated_by)` |

Last-write-wins rule, for tables whose route has `lww = true`: the incoming row replaces the local row only if `(incoming.updated_at, incoming.updated_by) > (local.updated_at, local.updated_by)`, comparing `updated_by` as text to break ties. Every node applies the same rule, so all nodes converge. On an `lww = true` table this rule overrides the collapse rule above: the fast path keeps, per primary key, the staged row with the greatest `(updated_at, updated_by)` (the earliest of equal versions), not the last row, so both paths agree even when `updated_at` goes backwards inside one batch.

```sql
INSERT INTO public.customer (...) SELECT ... FROM last l, jsonb_populate_record(NULL::public.customer, l.row_data) r
ON CONFLICT (customer_id) DO UPDATE SET ...
WHERE (EXCLUDED.updated_at, EXCLUDED.updated_by) > (customer.updated_at, customer.updated_by);
```

- Before that upsert, one statement joins the collapsed rows to existing local rows that differ and writes each one to `hs_conflict_log` with both versions and the decision. Losing writes are never silent.
- `hs_touch()` is a `BEFORE INSERT OR UPDATE` row trigger that sets `updated_by = current_setting('hubsync.node_id')`, and does nothing while `hubsync.applying = on`. On INSERT it sets `updated_at = clock_timestamp()`; on UPDATE it is monotonic: `updated_at = greatest(clock_timestamp(), OLD.updated_at + interval '1 microsecond')`, so a lagging node clock never moves a row's version backwards after it applied a newer remote row. `admin capture install` and agent config reconciliation install `hs_touch` and `hs_lww_nodelete` only while the table has an enabled LWW route, and remove them otherwise. While LWW is off, local writes get no touch stamping and hard DELETEs are not blocked; rows written or deleted in that window keep ordinary table semantics, and after re-enabling LWW those rows keep whatever `updated_at`/`updated_by` they then have. Re-run `admin backfill --table T` for rows that need to propagate after re-enabling, and expect LWW comparisons for rows stamped while LWW was off to use those stale versions, so they can lose to a newer version and be recorded in `hs_conflict_log`.
- Shared tables use soft delete (`deleted_at`). A hard `DELETE` on an LWW table fails the batch as `apply_failed`.
- Clock skew decides LWW winners. Run NTP on every node and alert when a node's clock differs from the hub's by more than 2 s (reported in `/v1/hello`).
- Future timestamp guard: the hub rejects an LWW row whose `updated_at` is greater than hub now plus `hub.lww_max_future_skew` (default 5m; 0 disables). Rejection goes through the existing `on_row_error` path (`block` or `dead_letter`) with the distinct internal classification `future_updated_at`; timestamps are never clamped, because clamping would make nodes disagree. `hubsync admin backfill` applies the same guard only when the table has an `updated_at` column of type `timestamp with time zone` (the exact type LWW requires) and refuses to emit such rows unless `--allow-future-timestamps` is given. A table whose `updated_at` is another type (text, integer, date, `timestamp without time zone`, and so on) is not cast or guarded; its rows are backfilled as ordinary data.
- Conflict operability: `hubsync admin conflicts list|show` inspect `hs_conflict_log`; `hubsync admin conflicts accept ID` re-emits the losing incoming row of a `local_won` conflict with a fresh version stamped by the node (and relays it) so it wins everywhere, recording the operator in the conflict row. It locks the local row it reads to stamp the version (and the upsert is version-guarded, retrying against a concurrently inserted row), so a concurrent local write is never overwritten by an older version and local and relayed data stay ordered. The fresh stamp is rounded up to one unit of the `updated_at` column's stored precision (1 µs for the default timestamp, 1 ms for `timestamptz(3)`, 1 s for `timestamptz(0)`), so it remains strictly greater after storage on reduced-precision columns and the emitted outbox row carries the same value as the stored local row; if the conflicting row is still unreadable after three attempts (for example a mismatched conflict primary key or row-level security), accept fails with a clear error instead of retrying forever.
- Tombstone GC: `hubsync admin lww purge-tombstones --older-than DUR` is a dry run by default. With `--confirm` it hard-deletes LWW rows whose `deleted_at` is older than the retention only when the hub cursor of every store peer that still expects incremental delivery has passed the hub commit that carried the deletion. Active peers always count; `disabled` and `blocked` peers count while within `hub.max_outbox_age` of their `last_seen` (or `created_at`), and a stale one still counts unless its cursor is below the channel's `purge_watermark:<channel>` in `hs_meta` (a missing or non-numeric watermark counts as 0, so it still counts) because below the watermark the delivery-gap check forces a load before incremental rows can resume; `needs_load` and `loading` peers take a fresh snapshot instead. If that commit cannot be proven from retained outbox history the row is refused; the proof decodes both the live tombstone candidate's primary key and the retained outbox `pk` to the table's primary-key column values (`jsonb_populate_record`, preserving a JSON-null `jsonb` key) rather than comparing JSON text, so a `timestamptz` key rendered in a different session `TimeZone`/offset or another non-canonical key spelling still matches its deletion commit. The purge transaction pins `standard_conforming_strings = on`, so quoted primary-key column names in the generated proof and delete statements parse identically regardless of session or role defaults. Hard delete runs with `hubsync.applying = 'on'` and `hs_lww_nodelete` permits it, so it is not captured. Hard-deleting a tombstone discards the version fence for that key, and the cursor check does not see a store's local `store->hub` outbox: a stale or offline store can still hold an older unacked outbox write for the key, and a store about to reload drains its pending local outbox batches for the tables it will replace before taking the snapshot (section 9), so such a write can reach the hub after the tombstone was purged. With no row left at the hub to lose the comparison, the older row is inserted and relayed, resurrecting the deleted row; the same happens whenever any store still has an older unsent outbox write for a purged key. Before `--confirm`, ensure spokes are caught up and drained (or their old outbox rows resolved), especially for shared store-writable LWW tables.
- Other unique constraints (for example a unique email) can still conflict across nodes. They surface as `apply_failed`; v1 does not resolve them.

### Failed batches

- A failure rolls back the whole batch transaction. The agent retries with backoff up to `max_attempts` (default 10), then the batch becomes `failed` and the peer `blocked` for that channel. Other channels keep flowing.
- For a batch pulled by a spoke the batch state lives on the hub, so the spoke reports an apply failure with `POST /v1/ack` result `failed`; the hub counts the attempt, and after `max_attempts` the batch is `failed` and the hub stops serving that channel to that node (`204`) until an operator runs `admin batch retry` or `skip`.
- `on_row_error` setting: `block` (default) keeps the channel blocked until an operator acts; `dead_letter` bisects the batch by transaction, writes failing transactions whole to `hs_dead_letter`, and applies the rest. A transaction is never partly applied. During bisection, deferrable foreign key, unique and exclusion constraints on permanent tables in schemas the applier role can use are set `IMMEDIATE` per candidate transaction and back to `DEFERRED`, so a deferred violation is attributed to the transaction that caused it; temporary and inaccessible schemas are ignored and constraint triggers are not fired early. Only SQLSTATE class 23 (integrity constraint violation) failures from forcing those constraints are dead-letterable; any other error there (for example an undefined constraint race, permission failure or cancellation) aborts bisection and rolls the whole batch back to retry as in block mode.
- `hubsync admin batch retry ID` clears `failed` and retries; `hubsync admin batch skip ID` marks it acked and advances the cursor, and records who did it. Skipping loses data on purpose and is logged at `WARN`.
- `hubsync admin deadletter replay ID` re-applies the stored transaction through the normal applier path with a deterministic replay batch id derived from the dead-letter id (enforcing hub route, origin and `owner_key` checks using the peer from `hs_applied_batch` and relaying on the hub), serialized per dead letter with an advisory lock, and marks it `replayed` with the operator; `hubsync admin deadletter discard ID` marks it `discarded` with the operator. Both refuse a dead letter that is no longer `pending`.

### Hub apply capacity

The hub runs `apply_workers` (default 16) connections. A batch is applied by one worker; batches from different spokes and channels run in parallel, while one peer and channel stays strictly serial. Each channel keeps its `reserved_workers`; the rest are shared in priority order.

## 9. Initial load and resync

A node enters `needs_load` when it is registered, when it was offline past `max_outbox_age` while `active` or `loading`, after a hub restore from backup, or when an operator forces it. Blocked and disabled nodes keep their status when offline past `max_outbox_age` and leave the purge floor by age instead; a later unblock or resume with a stale cursor is forced to `needs_load` by the delivery-gap check. A node leaves `needs_load` only through a completed load. Two paths cover the two data directions.

### Hub to spoke: snapshot load

1. The agent calls `/hello`; the hub answers `reload_required` and the node is `needs_load` or `loading`. Load preconditions: the local database needs a local `hs_node` row for the agent's node id (from `admin init`/registration) and the agent's database pool needs at least 2 connections, because the load transaction holds the table locks while drain and cutoff/cursor queries run as short statements on another pool connection. Before calling `/v1/load/begin`, the agent syncs config, reads the tables the load will replace and their channels from its local routes, and first drains those channels on the pool without table locks for up to four passes, each to a fixed per-channel cutoff read up front: the highest `hs_txn.commit_no` above the local `hs_cursor` peer `hub` among transactions with an `hs_outbox` row whose `table_name` is one of the loaded tables, stopping once the cursor reaches it. Repeating the unlocked pass catches loaded-table writes committed during the previous pass without letting a continuously written loaded table loop forever before locking. It then opens one local transaction, sets `SET LOCAL lock_timeout = '2s'`, takes `ACCESS EXCLUSIVE` locks on every such table, resets `lock_timeout` to 0 so TRUNCATE/COPY/deferred constraint checks at commit are not bounded by it, reads a new fixed cutoff per channel on the same loaded-table basis after the locks are held, and drains each channel again to that cutoff on the pool before asking the snapshot. Bounded cutoffs keep a channel shared with a busy `store->hub`-only table (whose writers keep committing) from inflating the locked drain or looping forever: that table's transactions stay above the cutoff and out of the drain's target, one batch can overshoot the cutoff by at most its whole transactions, and a cursor still below the cutoff with no ready batch is an error. If a conflicting lock is held past the lock timeout the load fails with `55P03 lock_not_available` (retryable; nothing is truncated), and if a drain push fails the local transaction rolls back before any local table is touched. The locks are held from before the second drain until the load commits, so no application write can commit between the drain and the snapshot/truncate; writers blocked on the lock run after the commit and are captured normally. Only the loaded user-table locks stay in the load transaction while the drain runs; the cutoff/channel/cursor queries use short pool statements so `hs_txn`/`hs_outbox`/`hs_cursor` are not locked for the whole COPY and janitor partition DETACH under `lock_timeout` is not blocked by a long load. If `/v1/load/begin` returns a table outside the locked set the agent aborts before `TRUNCATE`. An operator can run `hubsync admin node reload --node N --skip-outbox-drain` to set a per-node `hs_meta` override (`reload_skip_outbox_drain:<node>`): while the node is `needs_load`/`loading`, `/v1/hello` adds the `skip_outbox_drain` directive and the agent runs the load without draining a permanently failing local outbox; a successful `/v1/load/finish` deletes the override, and a normal `admin node reload` clears any stale override.
2. The hub sets the node to `loading` (when it was `needs_load`), opens one `REPEATABLE READ` transaction and exports its snapshot (`pg_export_snapshot()`); all table streams for this load attach to that snapshot (`/v1/load/{table}?snapshot=ID`), so the loaded data is consistent across tables.
3. In the same snapshot the hub reads, for each channel with an enabled `hub->store` route (and for a store node, a `store->store` relay route), `K = max(commit_no)` of the retained transactions of that channel, raised to the channel's `purge_watermark:<channel>` in `hs_meta` when the janitor has purged transactions above that maximum (or all of them). Because a snapshot that sees commit number K sees every lower one, the snapshot contains every transaction up to K; transactions up to a purge watermark are already in the hub tables and no longer in the outbox, so starting the cursor at K leaves no gap and no overlap.
4. For each `hub->store` table and (for a store) each `store->store` relayed table, the hub streams `COPY (SELECT ... WHERE <route filter for the node>) TO STDOUT (FORMAT csv)` through zstd. The filter sees the outbox shape `o.row_data` (`to_jsonb(t)`), `o.pk` (built from the table's catalog primary key columns), `o.op = 'I'`, and `:target` as the node id. When several routes match the table, an unfiltered route loads all rows; otherwise the route filters are ORed. A table with both a `hub->store` and a `store->store` route must use identical filters (section 6), since snapshot rows carry no origin to choose between them. The table's column names are sent in the `X-Columns-JSON` response header as a JSON string array encoded as pure ASCII: quote, backslash and control characters use their JSON escapes and DEL (`0x7f`) and every non-ASCII rune use `\uXXXX` (a UTF-16 surrogate pair above U+FFFF), so names containing commas, leading/trailing whitespace, DEL, control or non-ASCII characters round-trip without malformed-header rejection; the legacy comma-separated `X-Columns` header is also sent for older agents when every column name is unambiguous in it (non-empty, no comma, no surrounding whitespace, no control or DEL byte). The per-table COPY read transaction pins `standard_conforming_strings = on` after importing the snapshot, so generated column-name keys and route-filter literals keep backslashes literal regardless of the hub role or database default.
5. In the same local transaction that has held the table locks since before the second (locked) drain, the agent sets `hubsync.applying = on`, runs `TRUNCATE` on the loaded tables, and `COPY ... FROM STDIN` into them. The `hs_block_truncate` trigger allows this because `applying` is on. The transaction commits the truncate, copy and lock release together.
6. In one transaction the hub verifies the node is still `loading`, retires any open `hs_batch` rows (`ready`, `sent`, `failed`) for the node, consumes any `reload_skip_outbox_drain:<node>` override, upserts the node's `hs_cursor` rows with `acked_no = K` per channel and sets the node to `active`. If an operator moved the node to `disabled`, `blocked` or `needs_load` while the load ran, finish is rejected without overwriting that status and the snapshot is released. Transactions after K then flow through the normal path, with no gap and no overlap.

### Spoke to hub: backfill

Existing spoke-owned rows reach the hub through the normal path: `hubsync admin backfill --table T` copies current rows into the spoke's `hs_outbox` as `I` rows, 5,000 rows per transaction, each registered with `hs_register(channel, rows, bytes)` so it takes a commit number and byte total. Each chunk locks its rows `FOR SHARE`, so a concurrent writer waits until the chunk commits and then receives a higher commit number instead of letting a stale backfill image commit last. Backfill runs at the table's channel priority, so backfilling a stocktake table never delays `trading`. It refuses rows whose `updated_at` exceeds now plus `hub.lww_max_future_skew` unless `--allow-future-timestamps` is passed; the guard runs only when `updated_at` is `timestamp with time zone`, so a text, integer, date or `timestamp without time zone` column is neither cast nor checked.

### Resync commands

| Command | Effect |
| --- | --- |
| `hubsync admin node reload --node N [--skip-outbox-drain]` | Set `needs_load`; the next `/hello` triggers the snapshot load. The flag asks the loader to skip draining the local outbox (for a permanently failing local batch); normal reload clears the override, and load finish consumes it |
| `hubsync admin backfill --table T [--node N] [--allow-future-timestamps]` | Re-emit every current row of T from the local node as `I` rows; refuse future `timestamp with time zone` `updated_at` unless allowed |
| `hubsync admin conflicts list\|show\|accept ID` | Inspect LWW conflicts and re-emit a losing incoming row to accept it |
| `hubsync admin deadletter replay\|discard ID` | Re-apply a dead-lettered transaction or discard it (recording the operator) |
| `hubsync admin lww purge-tombstones --older-than DUR [--confirm]` | Dry-run or hard-delete old LWW tombstones proven acked by every active peer, and every disabled/blocked peer still within `hub.max_outbox_age` or whose cursor is at or above the channel purge watermark |
| `hubsync admin rewind --node N --to TS` | Run against the hub: move the hub's send cursors for spoke N back to transaction time TS, so the hub re-sends its changes to N (hub restored from backup) |
| `hubsync admin rewind --local --to TS` | Run against a spoke's own database: move the spoke's push cursor (`hs_cursor` peer `hub`) back to TS so it re-pushes its changes to the hub. Covers only outbox data still retained; older rows need `admin backfill` |
| `hubsync admin verify --table T --node N` | Compare row counts and per-key-range checksums between hub and spoke; both read transactions pin `TimeZone` (UTC), the other value-rendering session GUCs (`DateStyle`, `IntervalStyle`, `extra_float_digits`, `bytea_output`, `lc_monetary`) and `standard_conforming_strings = on` so checksums, key text and generated key-name literals do not depend on either database's defaults; exit 0 equal, 3 differences, 1 error |

### Rules

- A node in `needs_load` or `loading` does not pull batches and its agent does not run the normal push workers, but it may still push its own pending local outbox batches: the loader drains the channels of the tables it will replace in two bounded steps (before locking to a fixed cutoff, then under the table locks to a new fixed cutoff) so a reload never discards unpushed local writes while concurrent writers on `store->hub`-only tables cannot keep the drain looping. Its outbox keeps growing until the load finishes, bounded by `max_outbox_age`.
- A local outbox batch that fails permanently (a failed batch past `max_attempts`, a held `schema_mismatch`, or a delivery gap) otherwise aborts every load; `hubsync admin node reload --node N --skip-outbox-drain` is the explicit operator escape: hello advertises `skip_outbox_drain`, the agent skips both drains, and load finish consumes the override so later loads drain normally. A normal reload or node re-registration clears a stale override, and hello on an `active` node deletes a stale override left by a pre-fix/older hub that did not consume it. **Warning:** with `--skip-outbox-drain`, unpushed local rows of the loaded tables are truncated locally; those rows still remain in the outbox and later reach and are applied to the hub once the stuck batch clears (and the hub relays them to other stores), but origin exclusion means the hub never sends them back to this spoke, so the spoke stays diverged on those tables until another reload/backfill or manual copy. Resolve the stuck batch and run a normal reload to recover; if the batch was skipped/discarded, recover the local rows from backup or source.
- The load transaction has a 2 s `lock_timeout` only for acquiring its `ACCESS EXCLUSIVE` table locks, then resets `lock_timeout` to 0; a conflicting transaction makes the lock acquisition fail with `55P03 lock_not_available` and retry on the next hello/poll instead of queueing new writes behind the load indefinitely, while later TRUNCATE/COPY/deferred checks at commit are not aborted by that lock timeout.
- If a load is interrupted, the node stays `loading`; the next `/hello` restarts the load from step 2. The agent loads in one transaction, so the application never sees a partly loaded table.
- During a load the hub keeps a snapshot transaction open. This holds back vacuum and partition drops but not sync, so `max_concurrent_loads` defaults to 2 and large loads are best scheduled off-peak.

## 10. Operations

### Configuration

One YAML file per process, with environment variable overrides (`HUBSYNC_` prefix, double underscore for nesting). An environment override wins over the file: `HUBSYNC_DATABASE_URL` replaces a `database_url_file` in the file (the file is not read), and `HUBSYNC_DATABASE_URL_FILE` replaces a `database_url`; setting both forms in the environment is still rejected. Secrets are read from files, never inlined. Channels, tables and routes live in the hub database, written from the sync config (section 6), not in this file.

```yaml
node_id: store-017
role: agent                      # hub | agent
database_url: postgres://hubsync@127.0.0.1:5432/pos?sslmode=verify-full
database_url_file: ""            # secret form; set exactly one of database_url or database_url_file
log: { level: info, format: json }
compression: zstd                # zstd | gzip; agent push/pull/load and hub pull/load responses
agent:
  hub_url: https://hub.example.com
  token_file: /etc/hubsync/token
  tls_ca_file: /etc/hubsync/ca.pem   # optional
  tls_client_cert_file: /etc/hubsync/client.crt # optional hub mTLS client cert
  tls_client_key_file: /etc/hubsync/client.key  # optional key paired with tls_client_cert_file
  admin_listen: 127.0.0.1:9091   # /healthz /readyz /metrics, never public
  insecure_plaintext: false      # tests only: allow http:// hub_url
  poll_interval: 5s
  max_parallel_channels: 2
  max_attempts: 10
  data_dir: /var/lib/postgresql/18/docker # optional Postgres data dir for disk telemetry
  on_row_error: block            # optional, block | dead_letter; for hub-to-spoke batches (default block)
hub:                             # used when role: hub
  listen: :8443
  admin_listen: 127.0.0.1:9090   # /metrics, never public
  tls_cert_file: /etc/hubsync/tls.crt
  tls_key_file: /etc/hubsync/tls.key
  tls_client_ca_file: /etc/hubsync/clients-ca.pem # optional agent mTLS client CA (requires hub TLS)
  insecure_plaintext: false      # serve HTTP (in-process tests only)
  token_grace: 24h               # previous-token window after rotation; 0 revokes immediately
  apply_workers: 16
  pull_pool_size: 8              # DB request slots for pull, ack and load
  hello_pool_size: 8             # DB request slots for hello, config and auth
  admin_pool_size: 2             # DB request slots for console and admin handlers
  push_min_bytes_per_sec: 4096   # slow-upload watchdog for /v1/push
  push_max_duration: 30m         # max time for one /v1/push, including apply
  pull_min_bytes_per_sec: 4096   # slow-reader watchdog for /v1/pull
  pull_max_duration: 30m         # max time for one /v1/pull
  spool_dir: ""                  # bounded push spool dir; empty uses the system temp dir
  max_compressed_body: 268435456 # 256 MiB wire cap before decompression
  max_uncompressed_body: 1073741824 # 1 GiB decompressed batch cap
  max_decompression_ratio: 500   # decompressed:compressed guard past 64 MiB (0 disables)
  channel_backlog_limit: 2000000 # one store's unacked hub-outbox rows (all committed channel transactions above its cursor) before its push gets 429 channel_busy
  max_outbox_age: 168h
  max_concurrent_loads: 2
  load_ttl: 30m                  # release an unfinished load snapshot after this
  on_row_error: block            # block | dead_letter
  lww_max_future_skew: 5m        # reject LWW rows stamped further ahead; 0 disables
  console:                       # web console (D-026)
    enabled: true
    listen: ""                   # empty: served on admin_listen under /console/
    environment: prod            # sidebar label
    lag_target: 30s              # must be greater than 0
    public_url: ""               # install snippet base URL; empty uses the request host
    trusted_proxies: []          # CIDRs whose X-Forwarded-For/-Proto are trusted
    allow_plaintext_remote: false # override refusal of plaintext console on non-loopback
```

`--config` selects the file; without it `HUBSYNC_CONFIG`, then `/etc/hubsync/config.yaml`. `agent.tls_ca_file` (optional) names a PEM bundle trusted for the hub certificate in addition to the system roots; use it for private or self-signed CAs. `hub.tls_client_ca_file` (optional, requires hub TLS) enables agent mTLS: the hub requires a client certificate signed by that CA whose CN, DNS SAN or URI SAN equals the node id, and agents present `agent.tls_client_cert_file`/`agent.tls_client_key_file`. TLS is never disabled for the agent's connection to the hub. `SIGHUP` makes the hub re-read `hub.tls_cert_file`/`hub.tls_key_file` and, when set, `hub.tls_client_ca_file`, and the agent re-read `agent.tls_ca_file` and, when set, its client certificate/key pair, without a restart; a bad new file is refused and the old one keeps serving (D-037 item 5). At start the hub writes `hub.on_row_error` to `hs_meta` key `on_row_error` (D-029), which apply reads; `agent.on_row_error` (optional, default `block`, same values) is the spoke's own setting for the hub-to-spoke batches it applies and is never read from `hs_meta`.

The hub's `node_id` is always `hub`; spoke node ids must differ from it.

Console reads of growing history tables are bounded so one request cannot scale with the table: the Errors view returns at most the newest 200 dead letters and newest 1000 failed batches, Overview groups at most the newest 1000 failed batches, and a spoke detail event log returns at most the newest 200 events read from at most the newest 200 batches that can produce one (failed, or acked after at least one attempt), ordered by event time (`COALESCE(acked_at, created_at)` for acked batches and `created_at` for failed ones) so an old-created, recently acked batch is not dropped. When more failed batches exist than the 1000 cap, Errors and Overview set `failed_batches_truncated: true`; Errors group `count` and `first` then only cover the newest 1000, and Overview omits the uncovered-spoke "without a failed batch record" item because that spoke's batch may be older than the cap. Older dead letters and failed batches remain in PostgreSQL and are available through the admin CLI.

Database-level settings written by `hubsync admin init`: `hubsync.node_id`, `hubsync.max_txn_rows` (500000), `hubsync.cross_channel` (`reject`). `admin init` also records `hs_meta.applying_role` (the role running init), which limits `hubsync.applying = on` to that role; migration 00009 records it for fresh installs, and re-running `admin init` upgrades existing installs (doctor warns until then). Since migration 00011 the role is compiled into `hs_applying()`; a trigger on `hs_meta` regenerates the function whenever `applying_role` changes, so no restart or reconnect is needed. Migration 00016 hardens that SECURITY DEFINER refresh path with a fixed `search_path` and schema-qualified objects; migration 00017 pins `search_path = pg_catalog, pg_temp` on the capture/touch/commit helper trigger functions, schema-qualifies their control objects, and qualifies `hs_applying()`'s builtins and operator.

### PostgreSQL settings

Starting points; `docs/benchmarks/TUNING.md` records the measured effect of each.

| Setting | Hub | Spoke | Why |
| --- | --- | --- | --- |
| `wal_compression` | `zstd` | `zstd` | Outbox rows are compressible JSON |
| `max_wal_size` | 16 GB | 2 GB | Fewer checkpoints during bursts |
| `checkpoint_timeout` | 15 min | 15 min | Same |
| `idle_in_transaction_session_timeout` | 60 s (application roles) | 60 s | Keeps partition drops unblocked |
| `work_mem` (hubsync role) | 64 MB | 32 MB | Collapse step stays in memory |
| autovacuum on `hs_txn` | scale factor 0.01 | default | Commit-number updates create dead tuples |

### Metrics

| Metric | Type | Meaning |
| --- | --- | --- |
| `hubsync_outbox_rows{channel}` | gauge | Rows in live outbox partitions |
| `hubsync_outbox_partitions` | gauge | Number of attached daily partitions |
| `hubsync_default_partition_rows` | gauge | Rows in the DEFAULT partitions; must be 0 |
| `hubsync_peer_lag_seconds{peer,channel}` | gauge | Age of the oldest hub-to-peer transaction not acked by the peer (from the hub's `hs_txn` and `hs_cursor`; 0 when none is unacked) |
| `hubsync_peer_backlog_rows{peer,channel}` | gauge | Rows in the hub outbox waiting for the peer |
| `hubsync_peer_reported_lag_seconds{peer,channel}` | gauge | Age of the oldest store-to-hub transaction not acked, as last reported by the peer in `/v1/hello` telemetry (`lag.oldest_age_s`); absent until an active peer reports lag |
| `hubsync_peer_last_seen_timestamp{peer}` | gauge | Last successful `/hello` |
| `hubsync_batches_total{channel,direction,result}` | counter | Batches sent, applied, duplicate, failed |
| `hubsync_rows_applied_total{channel,table,path}` | counter | Rows applied, by fast or sequential path |
| `hubsync_rows_skipped_total{channel,table,reason}` | counter | Pushed rows the hub skipped (`reason=no_route`) |
| `hubsync_rows_rejected_total{channel,reason}` | counter | Pushed rows rejected by hub validation (`origin_mismatch`, `owner_violation`); the whole batch is rejected |
| `hubsync_apply_duration_seconds{channel}` | histogram | Time to apply one batch |
| `hubsync_commit_ticket_waiters` | gauge | Sessions waiting on the commit ticket lock, sampled from `pg_locks` |
| `hubsync_conflicts_total{table,decision}` | counter | Rows written to `hs_conflict_log` |
| `hubsync_lww_future_rejected_total{table}` | counter | LWW rows rejected by the future timestamp guard |
| `hubsync_clock_skew_seconds{peer}` | gauge | Peer clock minus hub clock |
| `hubsync_purge_blocked_reason{reason}` | gauge | 1 for each reason currently retaining janitor partitions (for example `unacked`, `open_transaction`, `pg_stat_activity_incomplete`) |
| `hubsync_stream_aborted_total{direction,reason}` | counter | Push/pull streams aborted by the deadline watchdog (`direction=push|pull`; `reason=slow|max_duration|error`) |
| `hubsync_db_pool_in_use{class}` | gauge | Hub DB request slots held, by class (`apply`, `pull`, `control`, `admin`) |
| `hubsync_db_pool_limit{class}` | gauge | Hub DB request slot limit, by class |
| `hubsync_db_pool_saturated_total{class}` | counter | Requests rejected because their DB request class was full |

### Alerts

- `trading` lag above 900 s for 10 minutes; `catalog` above 1 hour; `stocktake` above 6 hours. Trading and stocktake cover both hub-to-store outbox lag (`hubsync_peer_lag_seconds`) and store-to-hub peer-reported lag (`hubsync_peer_reported_lag_seconds`); catalog is hub-to-store outbox lag.
- `hubsync_peer_last_seen_timestamp` older than 1 hour for an active spoke.
- `hubsync_default_partition_rows` above 0, or fewer than 2 future partitions attached.
- `hubsync_commit_ticket_waiters` above 20 for 5 minutes (commit ceiling reached).
- Any batch in `failed`, or any peer channel `blocked`.
- `abs(hubsync_clock_skew_seconds)` above 2 on a node that uses LWW tables.

### Janitor

Every 5 minutes on every node: create daily partitions of `hs_txn` and `hs_outbox` up to 3 days ahead; detach and drop partitions that meet the purge rule (section 5); delete `hs_batch` rows acked more than 7 days ago and `hs_applied_batch` rows older than 30 days, in chunks of 10,000. If a DEFAULT partition holds rows, the janitor alerts and, for each such day, detaches the DEFAULT partition, creates the day partition, moves the rows with `INSERT ... SELECT` and `DELETE` in one transaction, and reattaches the DEFAULT partition. The janitor creates partitions one day at a time so one blocked day does not stop the others. `hs_ensure_partitions` creates a day's `hs_outbox` partition before its `hs_txn` partition (and repair/purge lock `hs_outbox` before `hs_txn`) so partition DDL takes the parent tables in the same order as capture and does not deadlock with a writing transaction (migration 00014).

### High availability and backup

- Hub processes are stateless; run two or more behind a load balancer. All state is in the hub's Postgres, so a standard primary and standby setup (Patroni or a managed service) is the HA story. There are no replication slots to recreate after a failover.
- `hs_commit_seq` is replicated with the database. After promotion, a gap in commit numbers is possible and harmless.
- Back up the hub with PITR. After restoring the hub to a point in the past, spokes may have acked data the hub no longer holds: run `hubsync admin rewind --local --to TS` on each spoke (so it re-pushes) and `hubsync admin rewind --node N --to TS` on the hub (so it re-sends), or `reload`, and expect duplicates, which are harmless. Spoke-origin rows older than the spoke's retained outbox partitions are recovered with `hubsync admin backfill`.
- A spoke restored from backup must run `hubsync admin node reload --node N`.

### Schema migrations (expand and contract)

1. Write migrations so each step is backward compatible: add columns as nullable or with a `DEFAULT`; never rename or drop a column in the same release that stops using it.
2. Roll out to the hub first, then to spokes. Until a spoke has the new column, a hub batch containing it is held by that spoke with `schema_mismatch` and retried; nothing is lost.
3. Spoke batches without the new column apply to the newer hub schema, and the column takes its default.
4. Drop old columns only after every node has the new code and no live outbox partition mentions the column.
5. After a migration on a statement-mode table, re-run `hubsync admin capture install` so the generated functions are current (it also picks the cheapest safe change filter for the table's column types, F-003). `capture verify` checks triggers, mode, key columns and relation kind; it does not compare function bodies, so it will not flag a function generated by an older release.
6. `hs_meta.schema_version` is set to the goose schema version after migrations run (up or down, and at node start) and reported in `/hello`.

### Security

- TLS everywhere; the hub's admin listener is bound to localhost or a private interface.
- The `hubsync` database role owns `hs_*` objects and can write synced tables; application roles cannot touch `hs_*`.
- Tokens are random, stored hashed on the hub, file-mounted on spokes with mode `0400`.
- Logs never contain row contents, only table, op, key and ids. Config redaction (`String`, `slog.LogValue` and `Redacted`) removes the agent token and every password form pgx accepts: URL userinfo (using libpq's `@` before the first `/` rule, including URLs with leading whitespace or any scheme case), `password`/`sslpassword` query parameters (after libpq's raw-space trim and percent-decoding of the key), and keyword/value `password`/`sslpassword`. It fails closed by replacing the whole value with `REDACTED` when raw `/` or extra `@` leaves userinfo ambiguous (including any `@` after a first `/` with no userinfo), malformed query pairs, or any other unparseable structure could hide part of a password.
- Audit log events drop attributes whose key names a credential (password, secret, token, authorization, cookie, hash) and redact any string value holding a run of 43 or more URL-safe base64 characters mixing upper and lower case, whatever its key. The heuristic can also redact long (43+ character) mixed-case identifiers or values with no separator as conservative collateral; single-case hex digests, UUIDs, timestamps and lower-case node ids stay untouched.

## 11. Go project layout and conventions

One module, one binary (`hubsync`) with `hub`, `agent` and `admin` subcommands. Go 1.23 or newer.

```text
hubsync/
  cmd/hubsync/main.go        # cobra root: hub | agent | admin ...
  internal/
    config/                  # YAML + env loading, validation
    db/                      # pgx pool, tx helpers, embedded goose migrations
    capture/                 # trigger SQL generation, install, verify
    outbox/                  # windows, cursor, batch cutter, resend (section 5)
    route/                   # route model, predicate builder, config_version
    wire/                    # NDJSON codec, gzip, batch header, error envelope
    hub/                     # HTTP server, auth, handlers, load sessions
    agent/                   # sync loop, backoff, config cache
    apply/                   # applier, table metadata cache, LWW, dead letter
    load/                    # snapshot load, backfill
    janitor/                 # purge jobs
    metrics/                 # Prometheus collectors
    admin/                   # CLI command implementations
    syncconf/                # sync config parse, validate, expand, diff (pure)
    sim/                     # deterministic simulator and chaos harness
  migrations/                # hs_* DDL (goose, embedded)
  sql/                       # all non-trivial SQL as .sql files, embedded
  test/                      # integration tests (testcontainers)
  docs/                      # this spec, runbooks
  Makefile  .golangci.yml  Dockerfile
```

### Libraries

| Need | Library |
| --- | --- |
| Postgres driver, pool, `COPY` | `github.com/jackc/pgx/v5` (`pgxpool`, `CopyFrom`) |
| HTTP router | `github.com/go-chi/chi/v5`, standard `net/http` server |
| CLI | `github.com/spf13/cobra` |
| Config | `gopkg.in/yaml.v3` plus a small env overlay |
| Migrations | `github.com/pressly/goose/v3` (embedded SQL) |
| Compression | `github.com/klauspost/compress/zstd`, standard `compress/gzip` |
| Metrics | `github.com/prometheus/client_golang` |
| IDs | `github.com/google/uuid` (UUIDv7) |
| Logging | standard `log/slog`, JSON handler |
| Tests | `testing`, `github.com/stretchr/testify`, `github.com/testcontainers/testcontainers-go`, `pgregory.net/rapid` |

No ORM. No global mutable state. Add other dependencies only with a one-line justification in the pull request.

### Conventions

- Every function that touches the network or database takes a `context.Context` first and honours cancellation.
- Time comes from a `Clock` interface so the simulator can control it. IDs and randomness are injectable the same way.
- Errors are wrapped with `%w`. Protocol failures are sentinel error values mapped to the codes in section 7 in exactly one place (`wire`).
- SQL lives in `sql/*.sql` with `//go:embed`; no string-built SQL except the generated routing predicate and table apply statements, which are built from catalog names with `pgx.Identifier.Sanitize()`.
- Every database operation that must be atomic uses one explicit transaction function: `db.InTx(ctx, func(tx pgx.Tx) error)`.
- Logs are structured (`node_id`, `peer`, `batch_id`, `table`); never log row contents.
- Table-driven tests; `golangci-lint` (govet, staticcheck, errcheck, gosec) must pass.
- CI matrix: Postgres 14, 16 and 18; `go test -race ./...`; integration tests behind the `integration` build tag; every pull request runs 3 seeds of the real-Postgres simulator (`make sim-db`, Postgres 18 service) and nightly runs 20 seeds with 6 spokes.

### Makefile targets

`make lint`, `make test`, `make itest` (`ITEST_GROUP=core|apply-sim|e2e|cluster` runs one CI group, `RACE=0` drops `-race`), `make bench-check` (performance guardrails, meaningful only on the CI runner), `make sim-db SEEDS=3` (real-Postgres simulator; `make sim` is the in-memory skeleton), `make build`, `make migrate-up`.

## 12. Testing strategy

The failures that matter (skipped rows, reordered writes, half-applied transactions, divergence after crashes) only show up under concurrency, bulk load and faults. So the simulator and the property tests are the main tests, not extras.

### Development loop

Every change, by the agent or a person, follows the same short test-first loop. Feedback comes from tests, not from reading code.

1. Write the failing test first: a unit test for pure logic, an integration test when Postgres is involved, and the matching test ID from the table below when one applies.
2. Make it pass with the smallest change. Run `make test` (unit, under 30 s) on every edit and `make itest PKG=<package>` for the package touched.
3. Run `make smoke` (Docker Compose stack, under 3 minutes) before every commit that touches `capture`, `outbox`, `wire`, `apply`, `route` or `hub`.
4. Commit only when green. One task per pull request, listing the test IDs it adds or closes.
5. Changes to ordering or apply code (`outbox`, `apply`, `capture`) get a second reviewer before merge.

Rules:

- Every bug and every failing simulator seed becomes a regression test before it is fixed.
- A flaky test is fixed or quarantined with a tracked issue the same day; tests are never retried to make CI pass.
- Line coverage of at least 85% on `outbox`, `apply`, `wire`, `route` and `capture` (`go test -cover`), checked in CI.
- `main` only moves when the `CI result` check is green.

### Layers

| Layer | Scope | Tooling | When it runs |
| --- | --- | --- | --- |
| Unit | Codec, backoff, predicate builder, column lists, LWW comparison, trigger code generator, batch cutting maths | `testing`, table-driven, no database | Every edit, every push |
| Integration | Real Postgres per test: capture triggers, commit ticket, cut queries, apply paths, purge; hub and N agents in one process over localhost HTTP | testcontainers, build tag `integration` | Every pull request, Postgres 14, 16, 18 |
| Property | Fast path equals sequential path; row mode equals statement mode; applying a batch k times equals once | `rapid` | Every pull request |
| Smoke | The real binaries and images in Docker Compose: two stores, two hub replicas, fault proxy | `make smoke`, build tag `smoke` | Before commits to core packages, every pull request |
| Simulation | Seeded random workload, including stocktake bursts, with injected faults; invariants checked at quiescence | `internal/sim` | 3 real-Postgres seeds (`make sim-db`) per pull request, 20 seeds / 6 spokes nightly; `make sim` is the in-memory skeleton |
| Benchmark | Capture overhead, commit ticket ceiling, `hs_applying()` cost, apply fast path; full cut, stream and apply throughput | `make bench-check` (build tags `integration bench`), `go test -bench`, `pgbench` scripts | Guardrails on every pull request and push to `main`, tracked against `main` history; full benchmarks nightly |
| Soak | 20 simulated spokes, nightly stocktakes, random faults, 72 hours | Compose stack plus `internal/sim` driver | Before each release |

### Docker environment

- `Dockerfile`: multi-stage build, static binary, distroless base, non-root user. `make image` builds `hubsync:dev`.
- `deploy/docker-compose.yml` services: `pg-hub` (postgres:18), `pg-store1` (postgres:18), `pg-store2` (postgres:16, to cover mixed versions), `hub-1` and `hub-2` behind `lb` (HAProxy), `agent-store1`, `agent-store2`, and `toxiproxy` between the agents and `lb` for link faults. An optional `observability` profile adds Prometheus and Grafana with the section 10 metrics.
- `deploy/seed/` holds a demo POS schema (`product`, `price`, `sale`, `sale_line`, `customer`, `stocktake`, `stocktake_line`, `stock_adjustment`) and `deploy/sync.yaml`, applied with `hubsync admin apply`.
- Make targets: `make up`, `make down`, `make logs`, `make psql NODE=store1`, `make reset` (drop volumes and reseed).
- Integration tests use testcontainers (one throwaway database per test); smoke, soak and manual checks use the Compose stack.

### Smoke suite (`make smoke`, under 3 minutes)

1. `docker compose up -d --wait`, then initialise nodes, install capture and register routes from `deploy/seed/`.
2. Insert a sale on store1: it appears on the hub within 30 s.
3. Change a store2 price on the hub: it appears on store2 only.
4. Post a 10,000-line stocktake on store1: header, lines and adjustments are on the hub, applied as one transaction.
5. Edit the same shared customer on both stores: all nodes converge and `hs_conflict_log` records the loser.
6. Cut the store1 link with toxiproxy for 30 s, keep writing, restore: store1 catches up with no loss.
7. Kill `hub-1` in the middle of a batch: no loss and no duplicate effect.
8. Compare row counts and per-table checksums across all nodes. Any mismatch exits non-zero and dumps service logs into `test/smoke/out/`.

### CI pipeline

| Stage | Command | Trigger | Budget |
| --- | --- | --- | --- |
| Plan | Decides whether the Postgres, image and simulation stages run (skipped when a pull request changes only documentation) | Every pull request | 2 min |
| Lint and unit | `golangci-lint`, `make docs-check`, `go vet -tags integration`, `make test` (with a pinned `promtool` installed for the alert-rule tests) | Every push | 5 min |
| Coverage gate | `scripts/coverage-gate.sh`: at least 85% on `outbox`, `apply`, `wire`, `route`, `capture` | Every push | 5 min |
| Integration and property | `make itest ITEST_GROUP=…` on Postgres 14, 16, 18 x core / apply-sim / e2e / cluster (12 parallel jobs); `-race` on 18 only | Every pull request that changes code | 30 min per job |
| Image and smoke | Image built once with the GitHub Actions layer cache, then `make smoke` | Every pull request that changes code | 15 min each |
| Short Postgres simulation | `make sim-db SEEDS=3` against a PostgreSQL 18 service | Every pull request that changes code | 10 min |
| Performance guardrails | `make bench-check` (build tag `bench`, GitHub runner only); `perfreport` compares every metric with the median of the last 10 `main` runs (history on the `perf-data` branch) and fails when a gated metric is more than 25% worse; the table goes to the job summary and a PR comment | Every pull request and push to `main` | 30 min |
| Benchmarks | `make bench` | Nightly | 60 min |
| Real-Postgres simulation | `make sim-db SEEDS=20 SPOKES=6` against a PostgreSQL 18 service | Nightly | 60 min |
| Soak | `make soak HOURS=72` | Before release | 72 h |

A final `CI result` job passes only when every stage above it passed or was skipped because the pull request changes only documentation; it is the one check branch protection requires.

Performance is tracked between runs. Each guardrail test logs its measurements as `PERF name=… value=… unit=… better=lower|higher gate=true|false` lines; `test/bench/cmd/perfreport` compares every metric with the median of the last 10 runs recorded from `main` and needs 3 of them before it judges a metric. A gated metric more than 25% worse than that baseline fails the check; ungated metrics are shown for context. Pushes to `main` (and manual runs of the Benchmarks workflow on `main`) append their run as one JSON line to `history.jsonl` on the `perf-data` branch, keeping the last 500. The report, with status, baseline, change and a trend sparkline per metric, goes to the job summary and to one pull-request comment that each run updates. The fixed guardrails in the test code still apply on top of the history check.

`make ci` runs lint, unit tests, integration tests, the image build, smoke and the in-memory `make sim` skeleton locally; it does not run the coverage gate, `make docs-check`, the pinned `promtool` install, the Postgres 14/16/18 matrix or the real-Postgres short simulation. CI runs the performance guardrails only on the GitHub runner because their rates and ratios depend on the machine. CI's real-Postgres short simulation is `make sim-db SEEDS=3` against a PostgreSQL server named by `HS_PG_DSN`.

### Simulator

- One seed fully determines the run: a hub, 3 to 20 spokes, random sales, catalog changes, shared edits and stocktakes (100,000 lines plus a posting) on random spokes, and a fault schedule.
- Faults: kill and restart any process at a random point (including between commit and ack); drop, duplicate, delay or cut HTTP requests and responses mid-stream; hold transactions open for minutes; abort transactions after capture; partition a spoke for hours of simulated time; restore the hub from an older snapshot.
- Invariants checked after faults stop and the system quiesces: (1) every spoke-owned row exists identically on the hub; (2) every hub-owned row exists identically on every active spoke; (3) shared tables are identical on all nodes; (4) every receiver applied each channel's transactions in the origin's commit order, each transaction whole (checked from an apply log the simulator keeps); (5) no batch is stuck; (6) `hs_conflict_log` explains every LWW decision; (7) all outbox partitions older than a day are droppable (the day comparison uses each database's UTC date, which stamps the partitions and `hs_txn` rows); (8) every LWW table has converged identically across nodes while clock skew stays within the 2 s bound (`I8_lww_convergence`).
- The real-Postgres simulator is `make sim-db` (`RunDB`): CI's short-simulation job runs 3 seeds against a PostgreSQL 18 service and nightly runs 20 seeds with 6 spokes. `make sim` is the in-memory skeleton: it builds the topology and runs only the invariant stubs, with no workload and no database.
- A failing seed is printed and replays exactly: `make sim-db SEEDS=1 SEED=<n>`.

### Required test cases

| ID | Scenario | Expected |
| --- | --- | --- |
| T-ORD-1 | T1 inserts first and commits after T2 | Both transactions sent; T2 before T1; nothing skipped |
| T-ORD-2 | Lower-xid transaction writes row X after a higher-xid transaction committed X (section 5 example) | Receiver ends with the origin's value of X |
| T-ORD-3 | A transaction stays open for 10 minutes | Other transactions keep syncing; it syncs after it commits |
| T-ORD-4 | Transaction aborts after taking a commit number | Gap in numbers; cursor passes it; nothing lost |
| T-ORD-5 | Savepoint rolled back after capture | Its rows and registration are absent |
| T-CAP-1 | Insert, update, delete in row mode | One outbox row each, with correct `op`, `pk`, full row |
| T-CAP-2 | Application transaction rolls back | No outbox or `hs_txn` row remains |
| T-CAP-3 | Primary key update in row mode | One `D` for the old key, one `I` for the new key |
| T-CAP-4 | Update that changes nothing, row and statement mode | No outbox row |
| T-CAP-5 | `TRUNCATE` on a synced table by the application | Exception |
| T-CAP-6 | Write while `hubsync.applying = on` | No outbox row |
| T-CAP-7 | Random bulk statements on twin tables, one per mode | Same outbox content apart from order inside a statement |
| T-CAP-8 | Primary key update on a statement-mode table | Exception, statement rolled back |
| T-CAP-9 | Transaction captures more than `max_txn_rows` | Exception before commit |
| T-CAP-10 | One transaction writes two channels with `cross_channel = reject` | Exception |
| T-BATCH-1 | Resend an unacked batch | Identical rows, same `batch_id` |
| T-BATCH-2 | One transaction larger than the channel's `max_rows` | Sent as one batch, applied whole |
| T-BATCH-3 | Random transaction sizes (property) | No batch ever splits a transaction |
| T-APPLY-1 | Same batch delivered twice | Second reply is `duplicate`; data unchanged |
| T-APPLY-2 | Crash between apply commit and ack | Retry returns `duplicate`; cursor advances once |
| T-APPLY-3 | Incoming column unknown locally | `409 schema_mismatch`; batch held; nothing dropped |
| T-APPLY-4 | Out-of-order foreign keys and cascades inside a batch | Applies with deferred constraints; final state matches origin |
| T-APPLY-5 | Poison transaction | Channel blocked after `max_attempts`; `skip` unblocks; `dead_letter` keeps it whole |
| T-APPLY-6 | Random change sequences, fast path vs sequential path (property) | Identical tables |
| T-APPLY-7 | Two rows swap a value under a secondary unique constraint | Sequential path used; correct result |
| T-CHAN-1 | 20 spokes run stocktakes while sales continue | `trading` p95 latency under 30 s throughout |
| T-CHAN-2 | Hub returns `429 channel_busy` for `stocktake` | `trading` unaffected; stocktake completes later with no loss |
| T-ROUTE-1 | Spoke A writes a relay table | Hub forwards to B and C, never back to A |
| T-ROUTE-2 | Per-store filter on `price` | Each store receives only its own rows |
| T-LWW-1 | Two spokes edit the same shared row | All nodes converge to the same winner; loser is in `hs_conflict_log` |
| T-LOAD-1 | New spoke loads while the hub keeps writing | After load the spoke equals the hub; no gap, no overlap |
| T-OPS-1 | Spoke offline past `max_outbox_age` | Excluded from purge; `active`/`loading` marked `needs_load`; `blocked`/`disabled` keep status; recovers by load |
| T-OPS-2 | Partition purge with an open old transaction and an unacked peer | Partition kept until both clear; then dropped |

### Benchmarks and thresholds

Full-scale results from `scripts/bench-full.sh` on a shared, loaded 12-CPU development host with `fsync=off` (`docs/benchmarks/RESULTS.md`). They are indicative, not target hardware.

| Threshold | Measured | Result |
| --- | --- | --- |
| Row-mode capture, 10-column single-row insert: at most 3x bare | 2.44x (1 connection) | pass |
| Statement-mode capture, 30,000-row update: at most 3x bare (F-003) | 2.95x | pass |
| Commit ticket ceiling: above 500 capturing commits/s | 1,341 commits/s peak | pass |
| Batch cut plus stream: 20,000 rows in under 1 s from a 10-million-row outbox | p95 186 ms | pass |
| Hub apply: 10,000 rows/s across 16 workers, 100 spokes posting stocktakes | 8,554 rows/s (13 million rows in 25 min) | miss on this host; re-measure on hub hardware before sizing a 100-store night |

CI guardrails (`make bench-check`, GitHub-hosted runner; gated metrics also fail on a more than 25% regression against `main` history):

| Metric | Guardrail | Notes |
| --- | --- | --- |
| `capture_row_ratio` | at most 3.75x bare | median of 5 alternating bare/captured rounds, single-row insert transactions; GitHub runners measure 2.65x to 3.32x for unchanged code, so the spec's 3x target is checked on a quiet host (above), not here |
| `commit_ticket_commits_per_s` | above 100 commits/s | spec target above 500 on target hardware |
| `hs_applying_vs_flag_only` | at most 1.5x the flag-only check | applied rows through capture and `hs_touch` with `hubsync.applying = on`; the 00009 table lookup measured about 9x |
| `apply_fast_path_speedup` | at least 2x the sequential path | 100,000 rows |

## 13. Delivery status

All five milestones are built. M0 to M3 met their gates. M4 met every gate except the 72-hour soak, which has not been run. The full history is in `CHANGELOG.md`; work after the milestones (December 2026 hardening) is listed at the end.

| Milestone | Delivered | Gate evidence | Status |
| --- | --- | --- | --- |
| M0. Foundations and test harness | Repo layout (section 11), config, `db` with embedded migrations, testcontainers harness with in-process hub and agents, Dockerfile and Compose stack with HAProxy and toxiproxy, smoke suite, CI pipeline and coverage gate, simulator skeleton, `Clock` and slog | `make ci` green; smoke suite matches checksums across all nodes in the Compose stack | done |
| M1. Capture, ordering, spoke-to-hub push | Commit ticket, row and statement capture, `admin init`, `admin capture install\|verify\|remove`, janitor partition creation, outbox cutter and resend, NDJSON wire with zstd and gzip, `/hello` and `/push`, token auth, sequential applier, agent push loop, capture and ceiling benchmarks | T-ORD-1 to 5, T-CAP-1 to 9, T-BATCH-1 to 3, T-APPLY-1 and 2; 100,000-line stocktake in one statement (`test/m1`); SIGKILL at random points while writers run (`test/chaos`) | done |
| M2. Channels, hub-to-spoke, routing, load | Per-channel cursors and priority, `cross_channel` policy, route predicates and `config_version`, `admin plan\|apply`, `/pull` and `/ack`, snapshot load, `admin backfill` and `node reload`, fast-path apply with sequential fallback, `schema_mismatch`, lag and skew metrics | T-APPLY-3 and 4, T-ROUTE-2, T-LOAD-1, T-CAP-10; 1 million hub rows loaded, then live changes at p95 under 30 s (`test/m2`) | done |
| M3. Relay, conflicts, admission, failures | Hub relay with original origin, LWW apply, `hs_touch`, `hs_conflict_log`, apply worker pool with `reserved_workers` and `429 channel_busy`, `max_attempts` and blocked channels, `admin batch retry\|skip`, dead letter by whole transaction, `admin ownership check`, `admin rewind`, partition purge | T-ROUTE-1, T-LWW-1, T-APPLY-5, T-CHAN-1 and 2, T-OPS-1 and 2 | done |
| M4. Hardening and release | Full simulator with every section 12 fault; nightly real-Postgres simulation (20 seeds, 6 spokes); full-scale benchmarks and tuning notes; `admin verify`; hub HA failover test and restore rehearsal; token rotation, TLS, privileges and log scrubbing; runbooks; release packaging | Simulator and nightly run green; HA failover test green (`test/ha`); restore rehearsal green (`test/restore`); benchmarks recorded (section 12) | done except the 72-hour soak |

### Open release gate

The M4 gate is a 72-hour soak with 20 simulated spokes, nightly stocktakes and random faults, ending with every invariant holding and no manual intervention. The driver, `make soak` and the manual Soak workflow are built (`docs/runbooks/soak.md`) and 15-minute soaks pass; the 72-hour run itself has not been recorded. Run it with `make soak HOURS=72` or the Soak workflow before tagging a release.

### Not verified on target environments

- Managed PostgreSQL services: Hubsync needs `ALTER DATABASE ... SET`, trigger creation and advisory locks. It is tested on self-managed PostgreSQL 14, 16 and 18 only; check each managed service before deploying there (section 15).
- Hub apply throughput on hub hardware (section 12).

### Hardening after the milestones (December 2026)

| Change | Where |
| --- | --- |
| Declarative ownership: pushed rows must carry the authenticated origin and, with `owner_key`, the node's `owner_id` | migration 00008, `internal/apply/ownership.go` |
| Capture cannot be silenced by `session_replication_role`; `hubsync.applying` honoured only for the recorded applier role | migration 00009 |
| LWW convergence: monotonic `hs_touch`, hub relays its winner back to a losing sender, future-timestamp guard | migration 00010, `internal/apply/relay.go` |
| Applier role check without a per-row table read | migration 00011 |
| Applying refresh/trigger search_path and schema qualification hardening | migration 00016 |
| Capture trigger search_path/temp table hardening and generated statement string mode | migration 00017 |
| Push ingress spools under deadlines before taking an apply slot; per-class request pools; failed-auth limiter | `internal/hub/push.go`, `pools.go`, `ratelimit.go` |
| Paused and blocked peers hold the purge floor while online and are excluded once offline past `max_outbox_age`; cutter refuses cursors behind purged history | `sql/janitor_purge_peer_acked.sql`, `sql/janitor_purge_mark_offline.sql`, `internal/outbox/cutter.go` |
| CI split into 12 parallel integration jobs; performance tracked against `main` history | section 12, `.github/workflows/` |

## 14. High-throughput workloads: stocktake

A stocktake is the peak load: each store scans about 100,000 count lines on handheld terminals (HHT) and then posts about 30,000 stock adjustments. The design keeps that burst away from sales traffic and makes sure a posting is never applied halfway.

### Data model for stocktake

| Table | Channel | Capture mode | Notes |
| --- | --- | --- | --- |
| `stocktake` (header) | `stocktake` | row | Status `counting`, `posted`, `cancelled` |
| `stocktake_line` | `stocktake` | statement | Append-only count lines; key `(store_id, stocktake_id, line_no)` |
| `stock_adjustment` | `stocktake` | statement | Written only by the posting transaction |
| `stock_movement` | `trading` | row | Sales, returns, receiving; never touched by stocktake |
| `stock_on_hand` | not synced | none | Derived from movements and adjustments on each node. If it must be synced, use statement mode in the `stocktake` channel so unchanged rows are skipped |

- **Posting is one transaction**: the header moves to `posted` and all adjustment rows are inserted together. It is captured, batched, sent and applied as one unit, so the hub never sees a posted header without its adjustments, or the reverse.
- **Adjustments, not overwrites**: syncing deltas (`stock_adjustment`) instead of mass-updating `stock_on_hand` keeps the burst append-only, avoids last-write-wins on stock levels, and lets the hub recompute stock exactly.
- **HHT ingest**: the store service writes count lines in chunks of 500 to 2,000 lines per transaction (multi-row `INSERT` or `COPY`), not one transaction per scan. That keeps capturing commits far below the commit ticket ceiling.

### Throughput budget

Design estimates. The measured hub apply rate on the development host was 8,554 rows/s (section 12), which puts a 100-store night at about 25 minutes instead of 22.

| Step | Volume | Expected time |
| --- | --- | --- |
| Capture at a store, scanning | 100,000 lines over hours | Not noticeable |
| Capture at a store, posting | 30,000 rows, one statement | Under 2x the bare insert time |
| Store outbox for one stocktake | about 130,000 rows, about 65 MB uncompressed | Dropped by partition after ack |
| Upload over a 2 Mbit/s store link | about 8 MB with zstd | About 35 seconds |
| Hub apply, 100 stores on one night | about 13 million rows | About 22 minutes at 10,000 rows/s |

### Controls that protect sales

- `stocktake` runs at priority 90 with no reserved workers; `trading` keeps 8 reserved hub workers and priority 20, so its latency target holds during a stocktake night (T-CHAN-1).
- Hub apply admission paces a store-to-hub burst: when no apply slot is free for a channel, that channel's push gets `429 channel_busy` while other channels keep running. Separately, `channel_backlog_limit` bounds one store's own unacked hub-outbox rows for a channel (rows waiting for its `/pull`); when that store's backlog passes the limit, its pushes on that channel get `429 channel_busy` with a 30 s retry. Other stores' pushes are never counted or throttled, and pulls stay open so the backlog can drain. The count is every committed `hs_txn` of the channel above that store's cursor, including transactions relayed by the hub from rows that store itself originated; if that store's pull on the channel is stuck or blocked, the backlog cannot drain and its pushes on the channel stay rejected until it pulls again. A channel with only `store->hub` routes (stocktake in `deploy/sync.yaml`) has no hub-outbox backlog; it is paced by apply admission and the store outbox. The data waits in the store outbox and is sent later; nothing is lost and order is kept.
- Head office can stagger posting times by region. Hubsync does not require it but benefits from it.

### Integrity guarantees under load

- Every transaction arrives whole, in the origin's commit order within its channel (section 5).
- Fast-path apply gives the same final state as replaying every row; the sequential path covers the cases where it would not (section 8).
- Retries, duplicates and crashes at any point are absorbed by `hs_applied_batch` and the immutable batch ranges.
- Capacity limits push back (`429`, `max_txn_rows`) instead of dropping or splitting data.

## 15. Risks and operator decisions

### Risks

| Risk | Impact | Mitigation | Status |
| --- | --- | --- | --- |
| Ordering logic skips or reorders writes | Silent data loss or wrong final values | Commit ticket (section 5); T-ORD tests; simulator commit-order invariant I4 | mitigated |
| Commit ticket ceiling reached | Capturing commits queue up | Batched HHT writes; one hub commit per batch; `hubsync_commit_ticket_waiters` alert; ceiling measured at 1,340 to 3,000 commits/s | mitigated |
| Fast path differs from sequential apply | Wrong final state in rare constraint cases | Sequential path for tables with secondary unique constraints or unique indexes and exclusion constraints; automatic fallback; T-APPLY-6 property test | mitigated |
| Stocktake burst delays sales | Late sales data at head office | Channels, reserved workers, `429 channel_busy` (section 14); T-CHAN-1 | mitigated |
| Cross-channel transactions rejected | Application errors after rollout | `admin plan` reports the layout; `split` for unrelated channels | depends on the application's channel layout |
| Trigger overhead on hot tables | Slower application writes | Statement mode for bulk tables; capture ratio gated in CI | mitigated |
| Offline spoke blocks outbox purge | Disk growth | `max_outbox_age`; `active`/`loading` nodes forced to reload, `blocked`/`disabled` leave floor by age (sections 5, 9) | mitigated |
| LWW clock skew picks a surprising winner | Lost edits on shared tables | NTP, skew alert, `hs_conflict_log`, `admin conflicts accept`; monotonic `hs_touch` and winner relay (migration 00010); future-timestamp guard | non-convergence fixed; skew within the bound still decides winners ([hub-assigned versions](design/hub-assigned-versions.md)) |
| Schema drift between nodes | Held batches, stalled sync | Expand and contract migrations; `schema_mismatch` holds instead of dropping; regenerate statement triggers | mitigated |
| Poison transactions | Channel blocked | `blocked` alert, `batch skip`, `dead_letter` by whole transaction, `deadletter replay\|discard` | mitigated |
| Hub restored from an older backup | Spokes ahead of the hub | `admin rewind` (both directions) and `reload`; idempotent apply; restore rehearsal test | mitigated |
| Origin spoofing | A spoke hides rows from another node or misattributes conflicts | The hub rejects any batch whose row `origin` is not the authenticated node and enforces `owner_key` where declared (migration 00008) | origin fixed; ownership is opt-in per table |
| Paused node loses history to purge | Unsent rows dropped and skipped on resume | `active` peers hold the purge floor, and so do `disabled`/`blocked` peers while online within `max_outbox_age`; after age exclusion the cutter and ack refuse cursors behind purged history and force a load | fixed |
| Capture bypass | Writes or `TRUNCATE` go uncaptured | Triggers are `ENABLE ALWAYS`; `capture verify` and `doctor` check `tgenabled` and role defaults; `hubsync.applying` honoured only for the recorded role (migrations 00009, 00011) | replica-role bypass fixed; dropping or disabling triggers by a privileged role is detectable, not preventable ([logical-decoding backend](design/logical-decoding-backend.md)) |
| Slow client pins hub resources | A slow link holds an apply slot, connection and transaction | Push spools under throughput and duration deadlines before admission; size and ratio caps; per-class request slots; failed-auth limiter | mitigated; apply still runs inside the push request and a slow pull holds a pull slot until its deadline ([ingest/apply split](design/ingest-apply-split.md)) |
| Auth limiter order and negative cache | Token lookups happen before rate limiting; a new node can be refused for up to 30 s | Documented in `docs/runbooks/limits.md` | accepted |
| Scope growth toward full SymmetricDS | Complexity | Non-goals in section 1; new features need a written design (`docs/design/`) | ongoing |

### Operator decisions

These are deployment choices, not open work. Each has a shipped default and is set in configuration.

| Decision | Shipped default | Where it is set |
| --- | --- | --- |
| Fleet size: spokes, stocktake size, stores per stocktake night | Built for the section 1 targets; tested with a 100,000-line stocktake, 100 spokes posting at once and 20 soak spokes | Channel `max_rows`, `reserved_workers`, priorities (`sync.yaml`); hub `apply_workers`, `channel_backlog_limit` |
| How HHTs write | Through the store's Postgres, in chunks of 500 to 2,000 lines (section 14). Offline HHTs need their own sync layer and are out of scope | Store application |
| Cross-channel transactions | `reject` | `hubsync.cross_channel` via `admin init` |
| Which tables are spoke-owned, hub-owned or shared | Declared per table and route; privileges enforce it, `admin ownership check` reports drift | `sync.yaml` routes, optional `owner_key` |
| Conflict rule for shared tables | Last-write-wins on `(updated_at, updated_by)`; a custom merge rule would be new work | Route `lww: true` |
| Where spoke databases run | Self-managed PostgreSQL 14 to 18 is tested; no extensions or logical decoding needed. A managed service must allow `ALTER DATABASE ... SET`, triggers and advisory locks | Deployment |
| Agent authentication | Bearer token over TLS; mTLS optional | `hub.tls_client_ca_file`, `agent.tls_client_cert_file` (`docs/runbooks/tls.md`) |
| Spoke-to-spoke relay | Off unless a route declares `store->store` | `sync.yaml` route `flows` |
