INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
SELECT $2, origin, table_name, op, pk, row_data
  FROM hs_stage
 WHERE table_name = $1
 ORDER BY commit_no, seq
