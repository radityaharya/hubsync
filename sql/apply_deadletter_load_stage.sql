INSERT INTO hs_stage (commit_no, seq, origin, table_name, op, pk, row_data)
SELECT commit_no, seq, origin, table_name, op, pk, row_data
  FROM hs_dl_full
 WHERE commit_no = ANY($1::bigint[])
 ORDER BY commit_no, seq
