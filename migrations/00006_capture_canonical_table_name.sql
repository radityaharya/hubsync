-- +goose Up
-- D-028 item 5: one canonical table-name spelling. hs_capture_row used to write
-- format('%I.%I', schema, relname) into hs_outbox.table_name, which quotes
-- reserved words, upper case, spaces and non-ASCII (app."order"), while
-- hs_table, sync.yaml, routes and apply use the unquoted <schema>.<relname>
-- (app.order). The function now writes the unquoted catalog names joined by a
-- dot. Row-mode triggers call this function, so they are fixed by migrating;
-- statement-mode functions are generated per table and need
-- `hubsync admin capture install --all`.
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION hs_capture_row() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  ch  text := TG_ARGV[0];
  org text := current_setting('hubsync.node_id');
  tbl text := TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME;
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

-- +goose Down
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION hs_capture_row() RETURNS trigger LANGUAGE plpgsql AS $$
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
