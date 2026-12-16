SELECT p.relname, c.relname
  FROM pg_class p
  JOIN pg_namespace pn ON pn.oid = p.relnamespace AND pn.nspname = 'public'
  JOIN pg_inherits i ON i.inhparent = p.oid
  JOIN pg_class c ON c.oid = i.inhrelid
 WHERE p.relname IN ('hs_txn', 'hs_outbox')
   AND c.relkind = 'r'
 ORDER BY p.relname, c.relname
