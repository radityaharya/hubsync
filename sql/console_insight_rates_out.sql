-- Changes acked by spokes per time bucket, in rows (row_count of acked batches).
SELECT (floor(extract(epoch FROM acked_at) / $3::double precision) * $3::double precision)::bigint AS bucket,
       sum(row_count)::bigint AS rows
FROM hs_batch
WHERE status = 'acked'
  AND acked_at >= $1
  AND acked_at <= $2
GROUP BY 1
ORDER BY 1
