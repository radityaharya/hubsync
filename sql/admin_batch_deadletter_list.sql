SELECT d.id, d.at, d.batch_id,
       coalesce(ab.peer, ''),
       coalesce(ch.channel, ''),
       d.commit_no, d.error, d.rows, d.status, d.resolved_at, d.resolved_by,
       jsonb_array_length(d.rows) AS row_count,
       coalesce(
         (SELECT array_agg(DISTINCT e->>'t' ORDER BY e->>'t')
          FROM jsonb_array_elements(d.rows) e),
         ARRAY[]::text[]
       ) AS tables
FROM hs_dead_letter d
LEFT JOIN LATERAL (
  SELECT a.peer
  FROM hs_applied_batch a
  WHERE a.batch_id = d.batch_id
  ORDER BY (a.applied_at = d.at) DESC, a.applied_at DESC, a.peer
  LIMIT 1
) ab ON true
LEFT JOIN LATERAL (
  SELECT t.channel
  FROM jsonb_array_elements(d.rows) e
  JOIN hs_table t ON t.table_name = e->>'t'
  ORDER BY t.channel
  LIMIT 1
) ch ON true
ORDER BY d.id DESC
LIMIT $1
