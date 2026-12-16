SELECT parent_ns.nspname || '.' || parent.relname,
       child_ns.nspname || '.' || child.relname,
       con.conname
  FROM pg_constraint con
  JOIN pg_class parent ON parent.oid = con.confrelid
  JOIN pg_namespace parent_ns ON parent_ns.oid = parent.relnamespace
  JOIN pg_class child ON child.oid = con.conrelid
  JOIN pg_namespace child_ns ON child_ns.oid = child.relnamespace
 WHERE con.contype = 'f'
   AND con.confupdtype = 'c'
   AND parent_ns.nspname || '.' || parent.relname = ANY($1::text[])
 ORDER BY 1, 2, 3
