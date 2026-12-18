SELECT DISTINCT t.table_name, t.channel, t.pk_cols
  FROM hs_table t
  JOIN hs_route r ON r.table_name = t.table_name
 WHERE r.enabled
   AND r.lww
 ORDER BY t.table_name
