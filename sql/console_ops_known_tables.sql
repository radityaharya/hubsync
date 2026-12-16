SELECT n.nspname || '.' || c.relname,
       coalesce((
         SELECT array_agg(a.attname ORDER BY k.ord)
           FROM pg_index i
           JOIN LATERAL unnest(i.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord) ON true
           JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
          WHERE i.indrelid = c.oid
            AND i.indisprimary
            AND k.ord <= i.indnkeyatts
       ), ARRAY[]::text[])
  FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE c.relkind = 'r'
   AND n.nspname NOT IN ('pg_catalog', 'information_schema')
   AND n.nspname NOT LIKE 'pg\_%'
   AND left(c.relname, 3) <> 'hs_'
 ORDER BY 1
