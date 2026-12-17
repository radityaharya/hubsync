SELECT name, generated, identity_always
  FROM (
    SELECT a.attname::text AS name,
           a.attgenerated <> '' AS generated,
           a.attidentity = 'a' AS identity_always,
           a.attnum AS ord
      FROM pg_attribute a
      JOIN pg_class c ON c.oid = a.attrelid
      JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE n.nspname = $1
       AND c.relname = $2
       AND a.attnum > 0
       AND NOT a.attisdropped
    UNION ALL
    -- The value fidelity marker key is accepted in row_data but is not a
    -- writable column; upserts pass each real column through hs_fx_col().
    SELECT hs_fx_key(), true, false, 2147483647
  ) cols
 ORDER BY ord
