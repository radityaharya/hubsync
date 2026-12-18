SELECT n.nspname, c.relname, t.tgname, t.tgenabled::text
  FROM pg_trigger t
  JOIN pg_class c ON c.oid = t.tgrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE NOT t.tgisinternal
   AND (t.tgname IN ('hs_no_truncate', 'hs_touch', 'hs_lww_nodelete')
        OR t.tgname LIKE 'hs_cap_%')
 ORDER BY n.nspname, c.relname, t.tgname
