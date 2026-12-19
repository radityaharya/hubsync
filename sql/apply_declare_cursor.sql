DECLARE hs_apply_cursor NO SCROLL CURSOR FOR
SELECT commit_no, seq, origin, table_name, op, pk, row_data
  FROM hs_stage
 WHERE table_name IN (
   SELECT jsonb_array_elements_text(
     current_setting('hubsync.apply_sequential_tables')::jsonb
   )
 )
 ORDER BY commit_no, seq
