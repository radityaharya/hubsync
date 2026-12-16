SELECT n.nspname || '.' || c.relname,
       ic.relname,
       coalesce((
         SELECT a.attname
           FROM unnest(i.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord)
           JOIN pg_attribute a
             ON a.attrelid = c.oid AND a.attnum = k.attnum AND NOT a.attisdropped
          WHERE k.ord = 1
       ), '') AS first_col
  FROM unnest($1::text[], $2::text[]) AS x(schema_name, table_name)
  JOIN pg_namespace n ON n.nspname = x.schema_name
  JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = x.table_name
  JOIN pg_index i ON i.indrelid = c.oid AND i.indisvalid AND i.indisready
  JOIN pg_class ic ON ic.oid = i.indexrelid
 ORDER BY 1, 2
