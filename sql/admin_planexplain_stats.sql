SELECT n.nspname || '.' || c.relname,
       c.reltuples::float8
  FROM unnest($1::text[], $2::text[]) AS x(schema_name, table_name)
  JOIN pg_namespace n ON n.nspname = x.schema_name
  JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = x.table_name
 ORDER BY 1
