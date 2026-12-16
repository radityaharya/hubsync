-- +goose Up
CREATE TABLE hs_txn (                -- one row per capturing transaction and channel
  day        date NOT NULL DEFAULT (now() AT TIME ZONE 'UTC')::date,  -- transaction start day
  txid       xid8 NOT NULL DEFAULT pg_current_xact_id(),
  channel    text NOT NULL,
  commit_no  bigint,                 -- set at commit (section 5); never NULL once visible to others
  row_count  int NOT NULL DEFAULT 0, -- rows this transaction captured in this channel
  PRIMARY KEY (day, txid, channel)
) PARTITION BY RANGE (day);
CREATE INDEX hs_txn_channel_commit_no_idx ON hs_txn (channel, commit_no);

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
CREATE INDEX hs_outbox_txid_channel_seq_idx ON hs_outbox (txid, channel, seq);
-- the janitor keeps daily partitions of hs_txn and hs_outbox for today and 3 days ahead;
-- DEFAULT partitions catch anything else and raise an alert when not empty
CREATE TABLE hs_txn_default    PARTITION OF hs_txn    DEFAULT;
CREATE TABLE hs_outbox_default PARTITION OF hs_outbox DEFAULT;

-- +goose StatementBegin
-- fails if hs_*_default holds rows for a requested day; see contract section 9 S1
CREATE FUNCTION hs_ensure_partitions(p_from date, p_days int) RETURNS int LANGUAGE plpgsql AS $$
DECLARE d date; t text; n int := 0;
BEGIN
  FOR i IN 0 .. p_days - 1 LOOP
    d := p_from + i;
    FOREACH t IN ARRAY ARRAY['hs_txn','hs_outbox'] LOOP
      IF to_regclass(format('public.%I', t || '_' || to_char(d, 'YYYYMMDD'))) IS NULL THEN
        EXECUTE format('CREATE TABLE public.%I PARTITION OF public.%I FOR VALUES FROM (%L) TO (%L)',
                       t || '_' || to_char(d, 'YYYYMMDD'), t, d, d + 1);
        n := n + 1;
      END IF;
    END LOOP;
  END LOOP;
  RETURN n;
END $$;
-- +goose StatementEnd

SELECT hs_ensure_partitions((now() AT TIME ZONE 'UTC')::date, 4);

-- +goose Down
DROP TABLE IF EXISTS hs_outbox, hs_txn CASCADE;
DROP FUNCTION IF EXISTS hs_ensure_partitions(date, int);
