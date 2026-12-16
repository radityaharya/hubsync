SELECT t.tgname, t.tgenabled::text
  FROM pg_trigger t
  JOIN pg_class c ON c.oid = t.tgrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = $1 AND c.relname = $2
   AND NOT t.tgisinternal
   AND t.tgname IN ('hs_touch', 'hs_lww_nodelete')
 ORDER BY t.tgname
