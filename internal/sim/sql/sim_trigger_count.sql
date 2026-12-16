SELECT count(*)
  FROM pg_trigger tg
  JOIN pg_class c ON c.oid = tg.tgrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = 'public'
   AND NOT tg.tgisinternal
   AND tg.tgname IN ('hs_cap_row', 'hs_cap_ins', 'hs_cap_upd', 'hs_cap_del',
                     'hs_no_truncate', 'hs_touch', 'hs_lww_nodelete')
