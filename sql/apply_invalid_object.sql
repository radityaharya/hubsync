SELECT EXISTS (
  SELECT 1
    FROM hs_stage
   WHERE table_name = $1
     AND (jsonb_typeof(pk) <> 'object' OR jsonb_typeof(row_data) <> 'object')
)
