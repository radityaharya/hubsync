-- +goose Up
-- Harden capture against the application session's search_path and pg_temp.
--
-- Capture trigger functions run inside the application transaction, under a
-- role that may hold TEMP (granted by default) and a schema of its own. A
-- temp table hs_outbox or hs_txn shadowed the unqualified INSERTs, so writes
-- committed but never reached the real outbox; a hostile schema with
-- hs_applying() placed before public could skip capture or forge applying.
-- Pin search_path = pg_catalog, pg_temp on the trigger entry points and
-- schema-qualify every control table, function and sequence with public., so
-- only the real public objects can satisfy a capture call.
--
-- hs_applying() stays a one-line SQL function the planner inlines; instead of
-- a function-level search_path its generated body qualifies
-- pg_catalog.current_setting and OPERATOR(pg_catalog.=).
--
-- Statement-mode functions generated per table get the same qualification
-- from the generator; existing installs refresh them with
-- `hubsync admin capture install --all` (migration 00017 does not rewrite
-- per-table function bodies).

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_applying_refresh() RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  apply_role text;
  body text;
BEGIN
  SELECT value INTO apply_role FROM public.hs_meta WHERE key = 'applying_role';
  IF apply_role IS NULL OR apply_role = '' THEN
    body := $b$SELECT coalesce(pg_catalog.current_setting('hubsync.applying', true), '') OPERATOR(pg_catalog.=) 'on'$b$;
  ELSE
    body := pg_catalog.format(
      $b$SELECT coalesce(pg_catalog.current_setting('hubsync.applying', true), '') OPERATOR(pg_catalog.=) 'on' AND current_user OPERATOR(pg_catalog.=) %L::name$b$,
      apply_role);
  END IF;
  EXECUTE pg_catalog.format(
    'CREATE OR REPLACE FUNCTION public.hs_applying() RETURNS boolean LANGUAGE sql STABLE AS %L',
    body);
END $$;
-- +goose StatementEnd

SELECT public.hs_applying_refresh();

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_register(p_channel text, p_rows bigint) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  chans  text   := coalesce(pg_catalog.current_setting('hubsync.txn_channels', true), '');
  rows_k text   := 'hubsync.rows_' || p_channel;
  total  bigint := coalesce(nullif(pg_catalog.current_setting('hubsync.txn_rows', true), ''), '0')::bigint + p_rows;
BEGIN
  IF total > pg_catalog.current_setting('hubsync.max_txn_rows')::bigint THEN
    RAISE EXCEPTION 'hubsync: transaction captures more than % rows; commit in smaller chunks',
      pg_catalog.current_setting('hubsync.max_txn_rows');
  END IF;
  PERFORM pg_catalog.set_config('hubsync.txn_rows', total::text, true);
  PERFORM pg_catalog.set_config(rows_k,
    (coalesce(nullif(pg_catalog.current_setting(rows_k, true), ''), '0')::bigint + p_rows)::text, true);
  IF NOT (p_channel = ANY (pg_catalog.string_to_array(chans, ','))) THEN
    IF chans <> '' AND pg_catalog.current_setting('hubsync.cross_channel') = 'reject' THEN
      RAISE EXCEPTION 'hubsync: one transaction may not write channels % and %', chans, p_channel;
    END IF;
    PERFORM pg_catalog.set_config('hubsync.txn_channels', pg_catalog.ltrim(chans || ',' || p_channel, ','), true);
    INSERT INTO public.hs_txn (channel) VALUES (p_channel);     -- its commit ticket fires at commit
  END IF;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_register(p_channel text, p_rows bigint, p_bytes bigint) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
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
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_commit_ticket() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  no bigint := nullif(pg_catalog.current_setting('hubsync.commit_no', true), '')::bigint;
BEGIN
  IF no IS NULL THEN
    PERFORM pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtext('hubsync.commit_ticket'));  -- held until this transaction ends
    no := pg_catalog.nextval('public.hs_commit_seq');
    PERFORM pg_catalog.set_config('hubsync.commit_no', no::text, true);
  END IF;
  UPDATE public.hs_txn
     SET commit_no = no,
         row_count = coalesce(nullif(pg_catalog.current_setting('hubsync.rows_' || NEW.channel, true), ''), '0')::int,
         byte_count = coalesce(nullif(pg_catalog.current_setting('hubsync.bytes_' || NEW.channel, true), ''), '0')::bigint
   WHERE day = NEW.day AND txid = NEW.txid AND channel = NEW.channel;
  RETURN NULL;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_capture_row() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  ch  text := TG_ARGV[0];
  org text := pg_catalog.current_setting('hubsync.node_id');
  tbl text := TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME;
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
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_block_truncate() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF NOT public.hs_applying() THEN
    RAISE EXCEPTION 'hubsync: TRUNCATE is not allowed on synced table %', TG_TABLE_NAME;
  END IF;
  RETURN NULL;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_touch_clock() RETURNS timestamptz LANGUAGE sql VOLATILE AS $$
  SELECT pg_catalog.clock_timestamp()
$$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_touch() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF public.hs_applying() THEN
    RETURN NEW;
  END IF;
  IF TG_OP = 'UPDATE' THEN
    NEW.updated_at := greatest(public.hs_touch_clock(), OLD.updated_at + interval '1 microsecond');
  ELSE
    NEW.updated_at := public.hs_touch_clock();
  END IF;
  NEW.updated_by := pg_catalog.current_setting('hubsync.node_id');
  RETURN NEW;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_block_lww_delete() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF public.hs_applying() THEN
    RETURN OLD;
  END IF;
  RAISE EXCEPTION 'hubsync: hard DELETE on last-write-wins table %; use soft delete (deleted_at)', TG_TABLE_NAME
    USING ERRCODE = 'P0001';
END $$;
-- +goose StatementEnd

-- Fidelity helpers are called from the pinned trigger functions above, so
-- their unqualified builtins inherit that safe search_path. Qualify the
-- control helpers they call and the catalog/builtin objects they use directly.

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_fx_sql(p_type oid) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
  k text := 'hubsync.fxm_' || p_type::text;
  c text := pg_catalog.current_setting(k, true);
  q text;
BEGIN
  IF c IS NOT NULL AND c <> '' THEN RETURN pg_catalog.substr(c, 3); END IF;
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
             pg_catalog.format('%L, CASE WHEN ($2).%I::text IS DISTINCT FROM ($1).%I::text THEN ($1).%I::text END',
                    a.attname, a.attname, a.attname, a.attname) AS f
        FROM pg_catalog.pg_type t
        JOIN pg_catalog.pg_attribute a ON a.attrelid = t.typrelid
        JOIN pg_catalog.pg_type ct ON ct.oid = a.atttypid
       WHERE t.oid = p_type AND a.attnum > 0 AND NOT a.attisdropped
         AND (CASE WHEN ct.typtype = 'd' THEN ct.typbasetype ELSE ct.oid END)
             IN (700, 701, 3802, 1021, 1022, 142, 3807)
    ) cols;
  q := coalesce(q, '');
  PERFORM pg_catalog.set_config(k, 'q:' || q, true);
  RETURN q;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_fx_col(p_val anyelement, p_row jsonb, p_col text) RETURNS anyelement LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
  m jsonb;
BEGIN
  IF NOT (p_row ? public.hs_fx_key()) THEN RETURN p_val; END IF;
  m := p_row -> public.hs_fx_key();
  IF NOT (m ? p_col) OR pg_catalog.pg_typeof(p_val) <> 'jsonb'::regtype THEN RETURN p_val; END IF;
  RETURN (m ->> p_col)::jsonb;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_fx_has(p_rel regclass) RETURNS boolean LANGUAGE sql AS $$
  SELECT public.hs_fx_sql(c.reltype) <> '' FROM pg_catalog.pg_class c WHERE c.oid = p_rel
$$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_fx_marker(r anyelement, j jsonb) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE
  q text := public.hs_fx_sql(pg_catalog.pg_typeof(r)::oid);
  m jsonb;
BEGIN
  IF q = '' THEN RETURN NULL; END IF;
  EXECUTE q INTO m USING r, pg_catalog.jsonb_populate_record(r, j);
  IF m = '{"i": {}, "s": {}}'::jsonb THEN RETURN NULL; END IF;
  RETURN m;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_fx_merge(r anyelement, j jsonb) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE m jsonb := public.hs_fx_marker(r, j);
BEGIN
  IF m IS NULL THEN RETURN j; END IF;
  IF m -> 's' <> '{}'::jsonb THEN
    RETURN j || (m -> 'i') || pg_catalog.jsonb_build_object(public.hs_fx_key(), m -> 's');
  END IF;
  RETURN j || (m -> 'i');
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_fx_text(r anyelement) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE
  ty oid  := pg_catalog.pg_typeof(r)::oid;
  k  text := 'hubsync.fxt_' || ty::text;
  c  text := pg_catalog.current_setting(k, true);
  q  text;
  m  jsonb;
BEGIN
  IF c IS NOT NULL AND c <> '' THEN
    q := pg_catalog.substr(c, 3);
  ELSE
    SELECT coalesce('SELECT jsonb_build_object(' || string_agg(
             pg_catalog.format('%L, ($1).%I::text', a.attname, a.attname), ', ' ORDER BY a.attnum) || ')', '')
      INTO q
      FROM pg_catalog.pg_type t
      JOIN pg_catalog.pg_attribute a ON a.attrelid = t.typrelid
      JOIN pg_catalog.pg_type ct ON ct.oid = a.atttypid
     WHERE t.oid = ty AND a.attnum > 0 AND NOT a.attisdropped
       AND (CASE WHEN ct.typtype = 'd' THEN ct.typbasetype ELSE ct.oid END)
           IN (700, 701, 142, 3802, 1021, 1022, 3807);
    PERFORM pg_catalog.set_config(k, 'q:' || q, true);
  END IF;
  IF q = '' THEN RETURN NULL; END IF;
  EXECUTE q INTO m USING r;
  RETURN m;
END $$;
-- +goose StatementEnd

-- +goose Down
-- Restore the definitions from migrations 00003, 00007, 00009, 00010,
-- 00012, 00013 and 00016 so a schema rollback to 16 matches a fresh 16.

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_applying_refresh() RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  apply_role text;
  body text;
BEGIN
  SELECT value INTO apply_role FROM public.hs_meta WHERE key = 'applying_role';
  IF apply_role IS NULL OR apply_role = '' THEN
    body := $b$SELECT coalesce(current_setting('hubsync.applying', true), '') = 'on'$b$;
  ELSE
    body := format(
      $b$SELECT coalesce(current_setting('hubsync.applying', true), '') = 'on' AND current_user = %L::name$b$,
      apply_role);
  END IF;
  EXECUTE format(
    'CREATE OR REPLACE FUNCTION public.hs_applying() RETURNS boolean LANGUAGE sql STABLE AS %L',
    body);
END $$;
-- +goose StatementEnd

SELECT public.hs_applying_refresh();

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_register(p_channel text, p_rows bigint) RETURNS void LANGUAGE plpgsql AS $$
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
CREATE OR REPLACE FUNCTION public.hs_register(p_channel text, p_rows bigint, p_bytes bigint) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  chans   text   := coalesce(current_setting('hubsync.txn_channels', true), '');
  rows_k  text   := 'hubsync.rows_' || p_channel;
  bytes_k text   := 'hubsync.bytes_' || p_channel;
  total   bigint := coalesce(nullif(current_setting('hubsync.txn_rows', true), ''), '0')::bigint + p_rows;
BEGIN
  IF total > current_setting('hubsync.max_txn_rows')::bigint THEN
    RAISE EXCEPTION 'hubsync: transaction captures more than % rows; commit in smaller chunks',
      current_setting('hubsync.max_txn_rows');
  END IF;
  PERFORM set_config('hubsync.txn_rows', total::text, true);
  PERFORM set_config(rows_k,
    (coalesce(nullif(current_setting(rows_k, true), ''), '0')::bigint + p_rows)::text, true);
  PERFORM set_config(bytes_k,
    (coalesce(nullif(current_setting(bytes_k, true), ''), '0')::bigint + p_bytes)::text, true);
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
CREATE OR REPLACE FUNCTION public.hs_commit_ticket() RETURNS trigger LANGUAGE plpgsql AS $$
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
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_capture_row() RETURNS trigger LANGUAGE plpgsql AS $$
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

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_block_truncate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NOT hs_applying() THEN
    RAISE EXCEPTION 'hubsync: TRUNCATE is not allowed on synced table %', TG_TABLE_NAME;
  END IF;
  RETURN NULL;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_touch_clock() RETURNS timestamptz LANGUAGE sql VOLATILE AS $$
  SELECT clock_timestamp()
$$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_touch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF hs_applying() THEN
    RETURN NEW;
  END IF;
  IF TG_OP = 'UPDATE' THEN
    NEW.updated_at := greatest(hs_touch_clock(), OLD.updated_at + interval '1 microsecond');
  ELSE
    NEW.updated_at := hs_touch_clock();
  END IF;
  NEW.updated_by := current_setting('hubsync.node_id');
  RETURN NEW;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_block_lww_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF hs_applying() THEN
    RETURN OLD;
  END IF;
  RAISE EXCEPTION 'hubsync: hard DELETE on last-write-wins table %; use soft delete (deleted_at)', TG_TABLE_NAME
    USING ERRCODE = 'P0001';
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_fx_sql(p_type oid) RETURNS text LANGUAGE plpgsql AS $$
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
CREATE OR REPLACE FUNCTION public.hs_fx_col(p_val anyelement, p_row jsonb, p_col text) RETURNS anyelement LANGUAGE plpgsql IMMUTABLE AS $$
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
CREATE OR REPLACE FUNCTION public.hs_fx_has(p_rel regclass) RETURNS boolean LANGUAGE sql AS $$
  SELECT hs_fx_sql(c.reltype) <> '' FROM pg_class c WHERE c.oid = p_rel
$$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_fx_marker(r anyelement, j jsonb) RETURNS jsonb LANGUAGE plpgsql AS $$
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
CREATE OR REPLACE FUNCTION public.hs_fx_merge(r anyelement, j jsonb) RETURNS jsonb LANGUAGE plpgsql AS $$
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
CREATE OR REPLACE FUNCTION public.hs_fx_text(r anyelement) RETURNS jsonb LANGUAGE plpgsql AS $$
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
