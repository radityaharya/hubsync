SELECT pk::text
  FROM hs_stage
 WHERE table_name = $1
   AND op = 'D'
 ORDER BY commit_no, seq
 LIMIT 1
