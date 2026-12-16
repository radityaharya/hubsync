DECLARE hs_apply_cursor NO SCROLL CURSOR FOR
SELECT commit_no, seq, table_name, op, pk, row_data
  FROM hs_stage
 ORDER BY commit_no, seq
