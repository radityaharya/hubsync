SELECT channel, capture_mode, pk_cols
  FROM hs_table
 WHERE table_name = $1
