SELECT d.id, d.at, d.batch_id, coalesce(b.peer, ''), coalesce(b.channel, ''),
       d.commit_no, d.error, d.rows, d.status, d.resolved_at, d.resolved_by,
       jsonb_array_length(d.rows) AS row_count,
       coalesce(
         (SELECT array_agg(DISTINCT e->>'t' ORDER BY e->>'t')
          FROM jsonb_array_elements(d.rows) e),
         ARRAY[]::text[]
       ) AS tables
FROM hs_dead_letter d
LEFT JOIN hs_batch b ON b.batch_id = d.batch_id
ORDER BY d.id DESC
LIMIT $1
