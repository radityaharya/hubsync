-- Table names are canonical unquoted "schema.table" (D-028), so look them up
-- by nspname/relname instead of to_regclass, which needs quoted identifiers
-- and raises "invalid name syntax" on PostgreSQL 14 for names like
-- public.Mixed Case.
SELECT t.table_name,
       coalesce(pg_get_userbyid(c.relowner), '')
  FROM unnest($1::text[]) AS t(table_name)
  LEFT JOIN pg_namespace n ON n.nspname = split_part(t.table_name, '.', 1)
  LEFT JOIN pg_class c ON c.relnamespace = n.oid
                      AND c.relname = substr(t.table_name, length(split_part(t.table_name, '.', 1)) + 2)
 ORDER BY t.table_name
