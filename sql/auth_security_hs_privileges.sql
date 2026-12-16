SELECT r.rolname, n.nspname || '.' || c.relname
  FROM pg_roles r
 CROSS JOIN pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = 'public'
   AND c.relname LIKE 'hs\_%' ESCAPE '\'
   AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
   AND NOT r.rolsuper
   AND r.rolname <> 'hubsync'
   AND r.rolname !~ '^pg_'
   AND (
     has_table_privilege(r.rolname, c.oid, 'SELECT')
     OR has_table_privilege(r.rolname, c.oid, 'INSERT')
     OR has_table_privilege(r.rolname, c.oid, 'UPDATE')
     OR has_table_privilege(r.rolname, c.oid, 'DELETE')
     OR has_table_privilege(r.rolname, c.oid, 'TRUNCATE')
     OR has_table_privilege(r.rolname, c.oid, 'REFERENCES')
     OR has_table_privilege(r.rolname, c.oid, 'TRIGGER')
   )
 ORDER BY r.rolname, c.relname
