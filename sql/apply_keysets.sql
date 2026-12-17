SELECT DISTINCT (
  SELECT COALESCE(jsonb_agg(col ORDER BY col), '[]'::jsonb)
    FROM jsonb_object_keys(row_data - hs_fx_key()) AS t(col)
)::text AS keyset
  FROM hs_stage
 WHERE table_name = $1
   AND op <> 'D'
 LIMIT 2
