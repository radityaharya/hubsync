SELECT ns.nspname || '.' || c.relname,
       con.conname
  FROM pg_constraint con
  JOIN pg_class c ON c.oid = con.conrelid
  JOIN pg_namespace ns ON ns.oid = c.relnamespace
 WHERE con.contype = 'u'
   AND ns.nspname || '.' || c.relname = ANY($1::text[])
 ORDER BY 1, 2
