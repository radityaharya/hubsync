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
  SELECT (SELECT count(*) FROM hs__ins), (SELECT max(hs__src.hs__sz) FROM hs__src), (SELECT coalesce(sum(hs__src.hs__sz), 0) FROM hs__src) INTO hs__cnt, hs__max, hs__bytes;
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
  SELECT (SELECT count(*) FROM hs__ins), (SELECT max(hs__src.hs__sz) FROM hs__src), (SELECT coalesce(sum(hs__src.hs__sz), 0) FROM hs__src) INTO hs__cnt, hs__max, hs__bytes;
  IF hs__max > 1048576 THEN
    RAISE EXCEPTION 'hubsync: row in % exceeds 1 MiB', 'public.stocktake_line';
  END IF;
  IF hs__cnt > 0 THEN PERFORM public.hs_register('stocktake', hs__cnt, hs__bytes); END IF;
  RETURN NULL;
END $$;

CREATE TRIGGER hs_cap_ins AFTER INSERT ON public.stocktake_line
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION public.hs_cap_stocktake_line_ins();

CREATE TRIGGER hs_cap_upd AFTER UPDATE ON public.stocktake_line
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION public.hs_cap_stocktake_line_upd();

CREATE TRIGGER hs_cap_del AFTER DELETE ON public.stocktake_line
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION public.hs_cap_stocktake_line_del();

ALTER TABLE public.stocktake_line ENABLE ALWAYS TRIGGER hs_cap_ins;
ALTER TABLE public.stocktake_line ENABLE ALWAYS TRIGGER hs_cap_upd;
ALTER TABLE public.stocktake_line ENABLE ALWAYS TRIGGER hs_cap_del;

CREATE TRIGGER hs_no_truncate BEFORE TRUNCATE ON public.stocktake_line
  FOR EACH STATEMENT EXECUTE FUNCTION public.hs_block_truncate();
ALTER TABLE public.stocktake_line ENABLE ALWAYS TRIGGER hs_no_truncate;
