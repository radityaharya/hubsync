SELECT v.col
  FROM hs_stage s
 CROSS JOIN LATERAL (VALUES ('updated_at'), ('updated_by')) AS v(col)
 WHERE s.table_name = $1
   AND s.op <> 'D'
   AND (NOT (s.row_data ? v.col) OR s.row_data -> v.col = 'null'::jsonb)
 ORDER BY s.commit_no, s.seq,
          CASE v.col WHEN 'updated_at' THEN 0 ELSE 1 END
 LIMIT 1
