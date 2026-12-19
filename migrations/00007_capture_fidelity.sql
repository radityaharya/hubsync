-- +goose Up
-- D-037 items 2 and 3: value fidelity, and the row size check in statement mode.
--
-- to_jsonb() is not a faithful image of a row: float -0 becomes 0, an xml value
-- loses its XML declaration, and a jsonb column holding the JSON value null (or
-- a jsonb[] element 'null') is read back by jsonb_populate_record as SQL NULL.
-- Capture keeps to_jsonb() as the row payload and, for a row with such a value,
-- replaces that column's value by its exact text form as a JSON string
-- ("f8":"-0", "x":"<?xml ...?><r/>", "ja":"{\"null\"}"). jsonb_populate_record
-- feeds a string to the column's input function, so every receiver, old or new,
-- rebuilds the exact value. A scalar jsonb column holding JSON null has no such
-- encoding (a JSON string would become a jsonb string), so those columns are
-- listed under ONE extra key, hs_fx_key() => {"<column>": "null"}, which is
-- longer than 63 bytes so no column can have that name. The receiver
-- (internal/apply/fidelity.go, sql/apply_columns.sql, sql/apply_keysets.sql)
-- accepts the key as a non-column, strips it from keysets, and passes each
-- upsert column through hs_fx_col(), which yields the JSON null literal for a
-- marked scalar jsonb column. A receiver without that rule rejects such a row
-- with schema_mismatch (unknown column) and holds the batch (roll out the hub
-- first); every other row, and every batch from an old agent, applies
-- unchanged.

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION hs_fx_key() RETURNS text LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT 'hubsync.row_text.v1.____________________________________________________'::text
$$;
-- +goose StatementEnd

-- +goose StatementBegin
-- The statement that compares, for composite type p_type, the text form of every
-- float4, float8, xml, jsonb, float4[], float8[] and jsonb[] column (or domain
-- over one) before ($1) and after ($2) a to_jsonb round trip. It returns
-- {"i": {col: exact text} for columns replaced inline, "s": {col: exact text}
-- for scalar jsonb columns}. '' when the type has no such column. Cached per
-- transaction ('q:' prefix: an unset custom setting reads as ''). xml[] is not
-- covered: array output drops the declaration before any cast can see it.
CREATE OR REPLACE FUNCTION hs_fx_sql(p_type oid) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
  k text := 'hubsync.fxm_' || p_type::text;
  c text := current_setting(k, true);
  q text;
BEGIN
  IF c IS NOT NULL AND c <> '' THEN RETURN substr(c, 3); END IF;
  SELECT CASE WHEN count(*) = 0 THEN ''
              ELSE 'SELECT jsonb_build_object(''i'', jsonb_strip_nulls(jsonb_build_object(' ||
                   coalesce(string_agg(f, ', ' ORDER BY n) FILTER (WHERE NOT scalar), '') ||
                   ')), ''s'', jsonb_strip_nulls(jsonb_build_object(' ||
                   coalesce(string_agg(f, ', ' ORDER BY n) FILTER (WHERE scalar), '') || ')))'
         END
    INTO q
    FROM (
      SELECT a.attnum AS n,
             (CASE WHEN ct.typtype = 'd' THEN ct.typbasetype ELSE ct.oid END) = 3802 AS scalar,
             format('%L, CASE WHEN ($2).%I::text IS DISTINCT FROM ($1).%I::text THEN ($1).%I::text END',
                    a.attname, a.attname, a.attname, a.attname) AS f
        FROM pg_type t
        JOIN pg_attribute a ON a.attrelid = t.typrelid
        JOIN pg_type ct ON ct.oid = a.atttypid
       WHERE t.oid = p_type AND a.attnum > 0 AND NOT a.attisdropped
         AND (CASE WHEN ct.typtype = 'd' THEN ct.typbasetype ELSE ct.oid END)
             IN (700, 701, 3802, 1021, 1022, 142, 3807)
    ) cols;
  q := coalesce(q, '');
  PERFORM set_config(k, 'q:' || q, true);
  RETURN q;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
-- The value of column p_col for an apply upsert: when p_row carries the
-- fidelity marker for p_col (a scalar jsonb column holding JSON null), the
-- marker's text is parsed as jsonb (the JSON null literal); otherwise p_val
-- is returned unchanged. p_val keeps the column's type.
CREATE OR REPLACE FUNCTION hs_fx_col(p_val anyelement, p_row jsonb, p_col text) RETURNS anyelement LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
  m jsonb;
BEGIN
  IF NOT (p_row ? hs_fx_key()) THEN RETURN p_val; END IF;
  m := p_row -> hs_fx_key();
  IF NOT (m ? p_col) OR pg_typeof(p_val) <> 'jsonb'::regtype THEN RETURN p_val; END IF;
  RETURN (m ->> p_col)::jsonb;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
-- True when the table has such a column.
CREATE OR REPLACE FUNCTION hs_fx_has(p_rel regclass) RETURNS boolean LANGUAGE sql AS $$
  SELECT hs_fx_sql(c.reltype) <> '' FROM pg_class c WHERE c.oid = p_rel
$$;
-- +goose StatementEnd

-- +goose StatementBegin
-- {"i": {...}, "s": {...}} for the columns of r that do not survive
-- to_jsonb -> jsonb_populate_record; NULL when none. j is to_jsonb(r).
CREATE OR REPLACE FUNCTION hs_fx_marker(r anyelement, j jsonb) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE
  q text := hs_fx_sql(pg_typeof(r)::oid);
  m jsonb;
BEGIN
  IF q = '' THEN RETURN NULL; END IF;
  EXECUTE q INTO m USING r, jsonb_populate_record(r, j);
  IF m = '{"i": {}, "s": {}}'::jsonb THEN RETURN NULL; END IF;
  RETURN m;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
-- j (= to_jsonb(r)) with the inline replacements and the scalar-jsonb marker key.
CREATE OR REPLACE FUNCTION hs_fx_merge(r anyelement, j jsonb) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE m jsonb := hs_fx_marker(r, j);
BEGIN
  IF m IS NULL THEN RETURN j; END IF;
  IF m -> 's' <> '{}'::jsonb THEN
    RETURN j || (m -> 'i') || jsonb_build_object(hs_fx_key(), m -> 's');
  END IF;
  RETURN j || (m -> 'i');
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
-- {"col": text form} of every float4, float8, xml, jsonb, float4[], float8[],
-- jsonb[] column of r (see hs_fx_sql); NULL when r has none. admin verify folds it into
-- the row checksum: to_jsonb(r) alone cannot see -0, a jsonb null or an XML
-- declaration.
CREATE OR REPLACE FUNCTION hs_fx_text(r anyelement) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE
  ty oid  := pg_typeof(r)::oid;
  k  text := 'hubsync.fxt_' || ty::text;
  c  text := current_setting(k, true);
  q  text;
  m  jsonb;
BEGIN
  IF c IS NOT NULL AND c <> '' THEN
    q := substr(c, 3);
  ELSE
    SELECT coalesce('SELECT jsonb_build_object(' || string_agg(
             format('%L, ($1).%I::text', a.attname, a.attname), ', ' ORDER BY a.attnum) || ')', '')
      INTO q
      FROM pg_type t
      JOIN pg_attribute a ON a.attrelid = t.typrelid
      JOIN pg_type ct ON ct.oid = a.atttypid
     WHERE t.oid = ty AND a.attnum > 0 AND NOT a.attisdropped
       AND (CASE WHEN ct.typtype = 'd' THEN ct.typbasetype ELSE ct.oid END)
           IN (700, 701, 142, 3802, 1021, 1022, 3807);
    PERFORM set_config(k, 'q:' || q, true);
  END IF;
  IF q = '' THEN RETURN NULL; END IF;
  EXECUTE q INTO m USING r;
  RETURN m;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
-- Row mode: as 00006, plus the marker on inserted and updated rows. A no-op
-- update (same jsonb) is still captured when the marker differs (0 to -0,
-- jsonb null to SQL NULL, an XML declaration added).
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
  IF TG_OP = 'UPDATE' AND jo = jn
     AND hs_fx_marker(OLD, jo) IS NOT DISTINCT FROM hs_fx_marker(NEW, jn) THEN RETURN NULL; END IF;  -- no-op update
  IF pg_column_size(coalesce(jn, jo)) > 1048576 THEN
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
-- Statement-mode trigger functions generated by newer releases embed calls
-- to these three helpers. Keep them as no-op pre-fidelity compatibility stubs
-- (like the 3-argument hs_register wrapper in 00012) so those triggers keep
-- capturing plain to_jsonb rows after rolling back below 00007, until an old
-- binary's capture install regenerates them. Re-applying 00007 replaces the
-- stubs with the real implementations.
DROP FUNCTION IF EXISTS hs_fx_text(anyelement);
DROP FUNCTION IF EXISTS hs_fx_merge(anyelement, jsonb);
DROP FUNCTION IF EXISTS hs_fx_col(anyelement, jsonb, text);
DROP FUNCTION IF EXISTS hs_fx_sql(oid);

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION hs_fx_key() RETURNS text LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT 'hubsync.row_text.v1.____________________________________________________'::text
$$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION hs_fx_has(p_rel regclass) RETURNS boolean LANGUAGE sql AS $$
  SELECT false
$$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION hs_fx_marker(r anyelement, j jsonb) RETURNS jsonb LANGUAGE plpgsql AS $$
BEGIN
  RETURN NULL;
END $$;
-- +goose StatementEnd
