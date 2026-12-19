SELECT a.attname::text,
       a.attgenerated <> '' AS generated,
       a.attidentity = 'a' AS identity_always,
       a.atttypmod,
       a.atttypid IN ('timestamp with time zone'::regtype,
                      'timestamp without time zone'::regtype) AS is_timestamp
  FROM pg_attribute a
  JOIN pg_class c ON c.oid = a.attrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = $1
   AND c.relname = $2
   AND a.attnum > 0
   AND NOT a.attisdropped
 ORDER BY a.attnum
