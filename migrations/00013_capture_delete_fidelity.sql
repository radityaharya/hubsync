-- +goose Up
-- D-037 item 3 for DELETE row_data. Row-mode capture used to merge the
-- fidelity marker only into inserted and updated rows; the old row image
-- written for a DELETE and for the delete half of a key-changing UPDATE was
-- plain to_jsonb (float -0 became 0, an XML declaration was dropped, a scalar
-- jsonb JSON null was unmarked), so route filters over deleted rows disagreed
-- with the same row's insert/update image. Merge OLD only when it is actually
-- written (DELETE or a key-changing UPDATE), never on an ordinary update, and
-- keep the byte estimate based on the pre-merge row images. Statement-mode
-- delete functions are generated per table and get the same change from
-- `hubsync admin capture install --all`.

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION hs_capture_row() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  ch  text := TG_ARGV[0];
  org text := current_setting('hubsync.node_id');
  tbl text := TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME;
  jn jsonb; jo jsonb; new_pk jsonb := '{}'; old_pk jsonb := '{}'; sz bigint; old_sz bigint; i int;
BEGIN
  IF hs_applying() THEN RETURN NULL; END IF;
  IF TG_OP <> 'DELETE' THEN jn := to_jsonb(NEW); END IF;
  IF TG_OP <> 'INSERT' THEN jo := to_jsonb(OLD); END IF;
  IF TG_OP = 'UPDATE' AND jo = jn
     AND hs_fx_marker(OLD, jo) IS NOT DISTINCT FROM hs_fx_marker(NEW, jn) THEN RETURN NULL; END IF;  -- no-op update
  sz := pg_column_size(coalesce(jn, jo));
  IF sz > 1048576 THEN
    RAISE EXCEPTION 'hubsync: row in % exceeds 1 MiB', tbl;
  END IF;
  FOR i IN 1 .. TG_NARGS - 1 LOOP
    IF jn IS NOT NULL THEN new_pk := new_pk || jsonb_build_object(TG_ARGV[i], jn -> TG_ARGV[i]); END IF;
    IF jo IS NOT NULL THEN old_pk := old_pk || jsonb_build_object(TG_ARGV[i], jo -> TG_ARGV[i]); END IF;
  END LOOP;
  IF TG_OP <> 'DELETE' THEN jn := hs_fx_merge(NEW, jn); END IF;
  IF TG_OP = 'UPDATE' AND old_pk <> new_pk THEN                       -- key change
    old_sz := pg_column_size(jo);
    jo := hs_fx_merge(OLD, jo);
    INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
    VALUES (ch, org, tbl, 'D', old_pk, jo), (ch, org, tbl, 'I', new_pk, jn);
    PERFORM hs_register(ch, 2, sz + old_sz);
  ELSIF TG_OP = 'DELETE' THEN
    jo := hs_fx_merge(OLD, jo);
    INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
    VALUES (ch, org, tbl, 'D', old_pk, jo);
    PERFORM hs_register(ch, 1, sz);
  ELSE
    INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
    VALUES (ch, org, tbl, left(TG_OP, 1), new_pk, jn);
    PERFORM hs_register(ch, 1, sz);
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
  tbl text := TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME;
  jn jsonb; jo jsonb; new_pk jsonb := '{}'; old_pk jsonb := '{}'; sz bigint; i int;
BEGIN
  IF hs_applying() THEN RETURN NULL; END IF;
  IF TG_OP <> 'DELETE' THEN jn := to_jsonb(NEW); END IF;
  IF TG_OP <> 'INSERT' THEN jo := to_jsonb(OLD); END IF;
  IF TG_OP = 'UPDATE' AND jo = jn
     AND hs_fx_marker(OLD, jo) IS NOT DISTINCT FROM hs_fx_marker(NEW, jn) THEN RETURN NULL; END IF;  -- no-op update
  sz := pg_column_size(coalesce(jn, jo));
  IF sz > 1048576 THEN
    RAISE EXCEPTION 'hubsync: row in % exceeds 1 MiB', tbl;
  END IF;
  FOR i IN 1 .. TG_NARGS - 1 LOOP
    IF jn IS NOT NULL THEN new_pk := new_pk || jsonb_build_object(TG_ARGV[i], jn -> TG_ARGV[i]); END IF;
    IF jo IS NOT NULL THEN old_pk := old_pk || jsonb_build_object(TG_ARGV[i], jo -> TG_ARGV[i]); END IF;
  END LOOP;
  IF TG_OP <> 'DELETE' THEN jn := hs_fx_merge(NEW, jn); END IF;
  IF TG_OP = 'UPDATE' AND old_pk <> new_pk THEN                       -- key change
    INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
    VALUES (ch, org, tbl, 'D', old_pk, jo), (ch, org, tbl, 'I', new_pk, jn);
    PERFORM hs_register(ch, 2, sz + pg_column_size(jo));
  ELSE
    INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
    VALUES (ch, org, tbl, left(TG_OP, 1),
            CASE WHEN TG_OP = 'DELETE' THEN old_pk ELSE new_pk END, coalesce(jn, jo));
    PERFORM hs_register(ch, 1, sz);
  END IF;
  RETURN NULL;
END $$;
-- +goose StatementEnd
