SELECT op::text
  FROM hs_stage
 WHERE table_name = $1
   AND op::text NOT IN ('I', 'U', 'D')
 LIMIT 1
