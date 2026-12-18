SELECT table_name, channel, capture_mode, coalesce(owner_key, '')
  FROM hs_table
 ORDER BY table_name
