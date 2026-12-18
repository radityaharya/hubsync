SELECT t.table_name, t.channel, t.capture_mode, t.pk_cols, coalesce(t.owner_key, ''),
       EXISTS (
         SELECT 1
           FROM hs_route r
          WHERE r.table_name = t.table_name
            AND r.enabled
            AND r.lww
       )
  FROM hs_table t
 ORDER BY t.table_name
