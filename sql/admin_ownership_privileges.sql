-- Table names are canonical unquoted "schema.table" (D-028), so resolve them
-- through pg_namespace/pg_class instead of passing them to
-- has_table_privilege as regclass text, which fails on names that need
-- quoting (reserved words, mixed case, spaces) or misreads them.
SELECT t.table_name, r.rolname, p.priv
  FROM unnest($1::text[], $2::text[]) AS t(table_name, owner)
  JOIN pg_namespace n ON n.nspname = split_part(t.table_name, '.', 1)
  JOIN pg_class c ON c.relnamespace = n.oid
                 AND c.relname = substr(t.table_name, length(split_part(t.table_name, '.', 1)) + 2)
 CROSS JOIN (
       SELECT rolname
         FROM pg_roles
        WHERE (cardinality($3::text[]) > 0 AND rolname = ANY($3::text[]))
           OR (cardinality($3::text[]) = 0
               AND NOT rolsuper
               AND rolname <> 'hubsync'
               AND rolname <> current_user
               AND rolname !~ '^pg_')
       ) r
 CROSS JOIN unnest(ARRAY['INSERT', 'UPDATE', 'DELETE', 'TRUNCATE']) WITH ORDINALITY AS p(priv, ord)
 WHERE r.rolname <> t.owner
   AND has_table_privilege(r.rolname, c.oid, p.priv)
 ORDER BY t.table_name, r.rolname, p.ord
