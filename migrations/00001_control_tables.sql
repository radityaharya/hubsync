-- +goose Up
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
  created_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE hs_channel (
  channel     text PRIMARY KEY CHECK (channel ~ '^[a-z][a-z0-9_]{0,30}$'),
  priority    int NOT NULL DEFAULT 100,          -- lower is served first
  max_rows    int NOT NULL DEFAULT 20000,        -- soft batch size
  max_bytes   bigint NOT NULL DEFAULT 33554432,  -- soft batch size, 32 MiB uncompressed
  reserved_workers int NOT NULL DEFAULT 0,       -- hub apply workers kept for this channel
  enabled     boolean NOT NULL DEFAULT true
);

CREATE TABLE hs_table (              -- one row per synced table, on every node
  table_name    text PRIMARY KEY,    -- schema-qualified, e.g. public.stocktake_line
  channel       text NOT NULL REFERENCES hs_channel,
  capture_mode  text NOT NULL CHECK (capture_mode IN ('row','statement')),
  pk_cols       text[] NOT NULL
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

-- +goose Down
DROP TABLE IF EXISTS hs_dead_letter;
DROP TABLE IF EXISTS hs_conflict_log;
DROP TABLE IF EXISTS hs_applied_batch;
DROP TABLE IF EXISTS hs_batch;
DROP TABLE IF EXISTS hs_cursor;
DROP TABLE IF EXISTS hs_route;
DROP TABLE IF EXISTS hs_table;
DROP TABLE IF EXISTS hs_channel;
DROP TABLE IF EXISTS hs_node;
DROP TABLE IF EXISTS hs_meta;
DROP SEQUENCE IF EXISTS hs_commit_seq;
DROP SEQUENCE IF EXISTS hs_outbox_seq;
