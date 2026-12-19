-- One scan of hs_stage for every table in the batch: what the fast path used to
-- ask in five separate per-table queries (invalid object, invalid op, has delete,
-- distinct key sets). Every row's key set is a subset of the table's key union,
-- so all non-delete rows share one key set exactly when each key occurs in every
-- one of them; that needs a count per (table, key), not a key list per row. The
-- keys are only read from non-delete rows whose row_data is an object, so a
-- malformed row is reported by invalid_object instead of failing
-- jsonb_object_keys.
WITH p AS (
  SELECT table_name,
         COALESCE(bool_or(jsonb_typeof(pk) <> 'object' OR jsonb_typeof(row_data) <> 'object'), false) AS invalid_object,
         min(op::text) FILTER (WHERE op::text NOT IN ('I', 'U', 'D')) AS invalid_op,
         COALESCE(bool_or(op = 'D'), false) AS has_delete,
         count(*) FILTER (WHERE op <> 'D' AND jsonb_typeof(row_data) = 'object') AS nrows
    FROM hs_stage
   GROUP BY table_name
), k AS (
  SELECT s.table_name, key, count(*) AS n
    FROM hs_stage s,
         LATERAL jsonb_object_keys(CASE WHEN s.op <> 'D' AND jsonb_typeof(s.row_data) = 'object'
                                        THEN s.row_data ELSE '{}'::jsonb END) AS key
   WHERE key <> hs_fx_key()
   GROUP BY s.table_name, key
), ks AS (
  SELECT table_name,
         bool_and(n = (SELECT nrows FROM p WHERE p.table_name = k.table_name)) AS uniform,
         jsonb_agg(key ORDER BY key)::text AS keyset
    FROM k
   GROUP BY table_name
)
SELECT p.table_name, p.invalid_object, p.invalid_op, p.has_delete,
       CASE WHEN p.nrows = 0 THEN 0
            WHEN ks.table_name IS NULL OR ks.uniform THEN 1
            ELSE 2 END AS keyset_count,
       CASE WHEN p.nrows > 0 THEN COALESCE(ks.keyset, '[]') END AS keyset
  FROM p LEFT JOIN ks USING (table_name)
