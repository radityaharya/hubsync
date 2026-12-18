SELECT id, at, table_name, pk::text, origin, decision,
       coalesce(local_row::text, 'null'), incoming::text,
       resolution, resolved_at, resolved_by
  FROM hs_conflict_log
 ORDER BY id DESC
 LIMIT $1
