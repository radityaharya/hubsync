SELECT count(*)
  FROM hs_stage
 WHERE table_name = $1
   AND op <> 'D'
   AND (row_data->>'updated_at')::timestamptz > $2::timestamptz
