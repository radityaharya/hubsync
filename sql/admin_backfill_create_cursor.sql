CREATE TEMP TABLE hs_backfill_cursor AS
SELECT false AS has_cursor, {{pk_select}}
  FROM {{table}} AS t
 WHERE false
