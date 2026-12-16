SELECT k
  FROM (
    SELECT jsonb_object_keys(
             CASE WHEN jsonb_typeof(pk) = 'object' THEN pk ELSE '{}'::jsonb END
           ) AS k
      FROM hs_stage
     WHERE table_name = $1
    UNION
    SELECT jsonb_object_keys(
             CASE WHEN jsonb_typeof(row_data) = 'object' THEN row_data ELSE '{}'::jsonb END
           )
      FROM hs_stage
     WHERE table_name = $1
  ) keys
 WHERE NOT (k = ANY($2::text[]))
 ORDER BY k
 LIMIT 1
