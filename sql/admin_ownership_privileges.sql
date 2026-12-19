SELECT t.table_name, r.rolname, p.priv
  FROM unnest($1::text[], $2::text[]) AS t(table_name, owner)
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
   AND has_table_privilege(r.rolname, t.table_name, p.priv)
 ORDER BY t.table_name, r.rolname, p.ord
