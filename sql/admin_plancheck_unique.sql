SELECT ns.nspname || '.' || c.relname,
       con.conname,
       con.contype::text
  FROM pg_constraint con
  JOIN pg_class c ON c.oid = con.conrelid
  JOIN pg_namespace ns ON ns.oid = c.relnamespace
 WHERE con.contype IN ('u', 'x')
   AND ns.nspname || '.' || c.relname = ANY($1::text[])
 ORDER BY 1, 2, 3
