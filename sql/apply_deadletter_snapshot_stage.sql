CREATE TEMP TABLE hs_dl_full ON COMMIT DROP AS
SELECT commit_no, seq, origin, table_name, op, pk, row_data
  FROM hs_stage
