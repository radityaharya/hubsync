SELECT child_ns.nspname || '.' || child.relname,
       parent_ns.nspname || '.' || parent.relname,
       con.conname,
       con.condeferrable
  FROM pg_constraint con
  JOIN pg_class child ON child.oid = con.conrelid
  JOIN pg_namespace child_ns ON child_ns.oid = child.relnamespace
  JOIN pg_class parent ON parent.oid = con.confrelid
  JOIN pg_namespace parent_ns ON parent_ns.oid = parent.relnamespace
 WHERE con.contype = 'f'
   AND child_ns.nspname || '.' || child.relname = ANY($1::text[])
   AND parent_ns.nspname || '.' || parent.relname = ANY($1::text[])
 ORDER BY 1, 2, 3
