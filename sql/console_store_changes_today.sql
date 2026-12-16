SELECT COALESCE(SUM(row_count), 0)::bigint
FROM hs_batch
WHERE peer = $1
  AND created_at >= $2
  AND status IN ('sent', 'acked', 'failed')
