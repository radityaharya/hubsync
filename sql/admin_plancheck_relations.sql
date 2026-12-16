SELECT t.schema_name || '.' || t.table_name,
       c.oid IS NOT NULL,
       coalesce(c.relkind::text, ''),
       coalesce(c.relispartition, false),
       coalesce((
         SELECT array_agg(a.attname ORDER BY k.ord)
           FROM pg_index i
           JOIN LATERAL unnest(i.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord) ON true
           JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
          WHERE i.indrelid = c.oid
            AND i.indisprimary
            AND k.ord <= i.indnkeyatts
       ), ARRAY[]::text[])
  FROM unnest($1::text[], $2::text[]) AS t(schema_name, table_name)
  LEFT JOIN pg_namespace n ON n.nspname = t.schema_name
  LEFT JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = t.table_name
 ORDER BY 1
