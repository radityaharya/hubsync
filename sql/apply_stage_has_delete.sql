SELECT EXISTS (
  SELECT 1
    FROM hs_stage
   WHERE table_name = $1
     AND op = 'D'
)
