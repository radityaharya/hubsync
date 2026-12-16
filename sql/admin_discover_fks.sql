-- Foreign keys declared by the tables of one schema. Constraints cloned onto
-- partitions (conparentid <> 0) are skipped. $1 = schema name.
SELECT child.relname::text,
       parent_ns.nspname::text || '.' || parent.relname::text
  FROM pg_constraint con
  JOIN pg_class child ON child.oid = con.conrelid
  JOIN pg_namespace child_ns ON child_ns.oid = child.relnamespace
  JOIN pg_class parent ON parent.oid = con.confrelid
  JOIN pg_namespace parent_ns ON parent_ns.oid = parent.relnamespace
 WHERE con.contype = 'f'
   AND con.conparentid = 0
   AND child_ns.nspname = $1
 ORDER BY 1, 2
