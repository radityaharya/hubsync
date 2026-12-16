SELECT r.rolname
  FROM pg_roles r
 WHERE NOT r.rolsuper
   AND r.rolname <> 'hubsync'
   AND r.rolname !~ '^pg_'
   AND has_column_privilege(r.rolname, 'public.hs_node', 'token_hash', 'SELECT')
 ORDER BY r.rolname
