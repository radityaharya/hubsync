DELETE FROM hs_table t
 WHERE NOT EXISTS (
   SELECT 1
     FROM unnest($1::text[]) AS k(table_name)
    WHERE k.table_name = t.table_name
 )
