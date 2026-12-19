-- +goose Up
-- +goose StatementBegin
-- Called by every capture trigger. Registers the transaction once per channel,
-- enforces the row limit and the cross-channel policy.
CREATE FUNCTION hs_register(p_channel text, p_rows bigint) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  chans  text   := coalesce(current_setting('hubsync.txn_channels', true), '');
  rows_k text   := 'hubsync.rows_' || p_channel;
  total  bigint := coalesce(nullif(current_setting('hubsync.txn_rows', true), ''), '0')::bigint + p_rows;
BEGIN
  IF total > current_setting('hubsync.max_txn_rows')::bigint THEN
    RAISE EXCEPTION 'hubsync: transaction captures more than % rows; commit in smaller chunks',
      current_setting('hubsync.max_txn_rows');
  END IF;
  PERFORM set_config('hubsync.txn_rows', total::text, true);
  PERFORM set_config(rows_k,
    (coalesce(nullif(current_setting(rows_k, true), ''), '0')::bigint + p_rows)::text, true);
  IF NOT (p_channel = ANY (string_to_array(chans, ','))) THEN
    IF chans <> '' AND current_setting('hubsync.cross_channel') = 'reject' THEN
      RAISE EXCEPTION 'hubsync: one transaction may not write channels % and %', chans, p_channel;
    END IF;
    PERFORM set_config('hubsync.txn_channels', ltrim(chans || ',' || p_channel, ','), true);
    INSERT INTO hs_txn (channel) VALUES (p_channel);     -- its commit ticket fires at commit
  END IF;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
-- Row mode. TG_ARGV[0] = channel; TG_ARGV[1..] = primary key column names.
CREATE FUNCTION hs_capture_row() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  ch  text := TG_ARGV[0];
  org text := current_setting('hubsync.node_id');
  tbl text := format('%I.%I', TG_TABLE_SCHEMA, TG_TABLE_NAME);
  jn jsonb; jo jsonb; new_pk jsonb := '{}'; old_pk jsonb := '{}'; i int;
BEGIN
  IF coalesce(current_setting('hubsync.applying', true), '') = 'on' THEN RETURN NULL; END IF;
  IF TG_OP <> 'DELETE' THEN jn := to_jsonb(NEW); END IF;
  IF TG_OP <> 'INSERT' THEN jo := to_jsonb(OLD); END IF;
  IF TG_OP = 'UPDATE' AND jo = jn THEN RETURN NULL; END IF;          -- no-op update
  IF pg_column_size(coalesce(jn, jo)) > 1048576 THEN
    RAISE EXCEPTION 'hubsync: row in % exceeds 1 MiB', tbl;
  END IF;
  FOR i IN 1 .. TG_NARGS - 1 LOOP
    IF jn IS NOT NULL THEN new_pk := new_pk || jsonb_build_object(TG_ARGV[i], jn -> TG_ARGV[i]); END IF;
    IF jo IS NOT NULL THEN old_pk := old_pk || jsonb_build_object(TG_ARGV[i], jo -> TG_ARGV[i]); END IF;
  END LOOP;
  IF TG_OP = 'UPDATE' AND old_pk <> new_pk THEN                       -- key change
    INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
    VALUES (ch, org, tbl, 'D', old_pk, jo), (ch, org, tbl, 'I', new_pk, jn);
    PERFORM hs_register(ch, 2);
  ELSE
    INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
    VALUES (ch, org, tbl, left(TG_OP, 1),
            CASE WHEN TG_OP = 'DELETE' THEN old_pk ELSE new_pk END, coalesce(jn, jo));
    PERFORM hs_register(ch, 1);
  END IF;
  RETURN NULL;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
-- Both modes: block TRUNCATE outside the loader.
CREATE FUNCTION hs_block_truncate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF coalesce(current_setting('hubsync.applying', true), '') <> 'on' THEN
    RAISE EXCEPTION 'hubsync: TRUNCATE is not allowed on synced table %', TG_TABLE_NAME;
  END IF;
  RETURN NULL;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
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
         row_count = coalesce(nullif(current_setting('hubsync.rows_' || NEW.channel, true), ''), '0')::int
   WHERE day = NEW.day AND txid = NEW.txid AND channel = NEW.channel;
  RETURN NULL;
END $$;
-- +goose StatementEnd

-- fires once per registered channel, at commit, after the transaction's other work
CREATE CONSTRAINT TRIGGER hs_commit_ticket AFTER INSERT ON hs_txn
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hs_commit_ticket();

-- +goose Down
DROP TRIGGER IF EXISTS hs_commit_ticket ON hs_txn;
DROP FUNCTION IF EXISTS hs_commit_ticket();
DROP FUNCTION IF EXISTS hs_block_truncate();
DROP FUNCTION IF EXISTS hs_capture_row();
DROP FUNCTION IF EXISTS hs_register(text, bigint, bigint);
DROP FUNCTION IF EXISTS hs_register(text, bigint);
-- Compatibility stubs left by migration 00007's Down for newer statement-mode
-- trigger functions are meaningless once capture itself is gone.
DROP FUNCTION IF EXISTS hs_fx_marker(anyelement, jsonb);
DROP FUNCTION IF EXISTS hs_fx_has(regclass);
DROP FUNCTION IF EXISTS hs_fx_key();
