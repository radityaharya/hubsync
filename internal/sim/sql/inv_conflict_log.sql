SELECT id, table_name, pk::text, origin, decision,
       coalesce(local_row::text, 'null'), incoming::text
  FROM hs_conflict_log
 ORDER BY id
