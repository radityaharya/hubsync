SELECT coalesce(string_agg(DISTINCT table_name, ',' ORDER BY table_name), '')
  FROM hs_dl_full
 WHERE commit_no = $1
