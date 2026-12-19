SELECT table_name, channel, capture_mode, pk_cols, coalesce(owner_key, '')
  FROM hs_table
 ORDER BY table_name
