SELECT n.nspname, c.relname, t.tgname, t.tgenabled::text
  FROM pg_trigger t
  JOIN pg_class c ON c.oid = t.tgrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE NOT t.tgisinternal
   AND (t.tgname = 'hs_no_truncate' OR t.tgname LIKE 'hs_cap_%')
 ORDER BY n.nspname, c.relname, t.tgname
