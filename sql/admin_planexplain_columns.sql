SELECT n.nspname || '.' || c.relname,
       a.attname,
       t.typname,
       a.attnotnull
  FROM unnest($1::text[], $2::text[]) AS x(schema_name, table_name)
  JOIN pg_namespace n ON n.nspname = x.schema_name
  JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = x.table_name
  JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
  JOIN pg_type t ON t.oid = a.atttypid
 ORDER BY 1, a.attnum
