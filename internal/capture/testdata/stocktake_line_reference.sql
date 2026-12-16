CREATE FUNCTION hs_cap_stocktake_line_ins() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE cnt bigint;
BEGIN
  IF coalesce(current_setting('hubsync.applying', true), '') = 'on' THEN RETURN NULL; END IF;
  INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
  SELECT 'stocktake', current_setting('hubsync.node_id'), 'public.stocktake_line', 'I',
         jsonb_build_object('store_id', n.store_id, 'stocktake_id', n.stocktake_id, 'line_no', n.line_no),
         to_jsonb(n)
  FROM new_rows n;
  GET DIAGNOSTICS cnt = ROW_COUNT;
  IF cnt > 0 THEN PERFORM hs_register('stocktake', cnt); END IF;
  RETURN NULL;
END $$;

CREATE FUNCTION hs_cap_stocktake_line_upd() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE cnt bigint;
BEGIN
  IF coalesce(current_setting('hubsync.applying', true), '') = 'on' THEN RETURN NULL; END IF;
  IF EXISTS (SELECT 1 FROM old_rows o WHERE NOT EXISTS (
               SELECT 1 FROM new_rows n
               WHERE (n.store_id, n.stocktake_id, n.line_no) = (o.store_id, o.stocktake_id, o.line_no))) THEN
    RAISE EXCEPTION 'hubsync: primary key of public.stocktake_line cannot change in statement mode';
  END IF;
  INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
  SELECT 'stocktake', current_setting('hubsync.node_id'), 'public.stocktake_line', 'U',
         jsonb_build_object('store_id', n.store_id, 'stocktake_id', n.stocktake_id, 'line_no', n.line_no),
         to_jsonb(n)
  FROM new_rows n
  JOIN old_rows o ON (o.store_id, o.stocktake_id, o.line_no) = (n.store_id, n.stocktake_id, n.line_no)
  WHERE to_jsonb(n) IS DISTINCT FROM to_jsonb(o);
  GET DIAGNOSTICS cnt = ROW_COUNT;
  IF cnt > 0 THEN PERFORM hs_register('stocktake', cnt); END IF;
  RETURN NULL;
END $$;

CREATE TRIGGER hs_cap_ins AFTER INSERT ON public.stocktake_line
  REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION hs_cap_stocktake_line_ins();
CREATE TRIGGER hs_cap_upd AFTER UPDATE ON public.stocktake_line
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION hs_cap_stocktake_line_upd();
CREATE TRIGGER hs_cap_del AFTER DELETE ON public.stocktake_line
  REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION hs_cap_stocktake_line_del();
CREATE TRIGGER hs_no_truncate BEFORE TRUNCATE ON public.stocktake_line
  FOR EACH STATEMENT EXECUTE FUNCTION hs_block_truncate();
