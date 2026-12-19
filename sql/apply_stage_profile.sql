-- One scan of hs_stage for every table in the batch: what the fast path used to
-- ask in five separate per-table queries (invalid object, invalid op, has delete,
-- distinct key sets). The key set is only computed for non-delete rows whose
-- row_data is an object, so a malformed row is reported by invalid_object
-- instead of failing jsonb_object_keys.
SELECT table_name,
       COALESCE(bool_or(jsonb_typeof(pk) <> 'object' OR jsonb_typeof(row_data) <> 'object'), false) AS invalid_object,
       min(op::text) FILTER (WHERE op::text NOT IN ('I', 'U', 'D')) AS invalid_op,
       COALESCE(bool_or(op = 'D'), false) AS has_delete,
       count(DISTINCT keyset)::int AS keyset_count,
       min(keyset) AS keyset
  FROM (
    SELECT table_name, pk, row_data, op,
           CASE WHEN op <> 'D' AND jsonb_typeof(row_data) = 'object' THEN (
             SELECT COALESCE(jsonb_agg(col ORDER BY col), '[]'::jsonb)
               FROM jsonb_object_keys(row_data - hs_fx_key()) AS t(col)
           )::text END AS keyset
      FROM hs_stage
  ) s
 GROUP BY table_name
