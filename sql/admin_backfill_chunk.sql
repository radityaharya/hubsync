WITH chunk AS MATERIALIZED (
  SELECT {{pk_select}}, hs_fx_merge(t, to_jsonb(t)) AS row_data  -- D-037.3: keep jsonb null, -0 and XML declarations
    FROM {{table}} AS t
    CROSS JOIN hs_backfill_cursor AS c
   WHERE NOT c.has_cursor
      OR ({{t_pk_row}}) > ({{c_pk_row}})
   ORDER BY {{t_pk_order}}
   LIMIT $1::bigint
   FOR SHARE
),
ins AS (
  INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
  SELECT $2::text,
         current_setting('hubsync.node_id'),
         $3::text || '.' || $4::text,  -- canonical unquoted <schema>.<relname> (D-028 item 5)
         'I',
         jsonb_build_object({{pk_json_args}}),
         ch.row_data
    FROM chunk AS ch
   ORDER BY {{chunk_pk_order}}
  RETURNING pg_column_size(row_data) AS sz
),
cur AS (
  SELECT {{chunk_pk_select}}
    FROM chunk
   ORDER BY {{chunk_pk_order_desc}}
   LIMIT 1
)
UPDATE hs_backfill_cursor AS c
   SET has_cursor = true,
       {{cursor_set}}
  FROM cur
 RETURNING (SELECT count(*) FROM ins)::bigint AS inserted_rows,
           (SELECT coalesce(sum(sz), 0) FROM ins)::bigint AS inserted_bytes
