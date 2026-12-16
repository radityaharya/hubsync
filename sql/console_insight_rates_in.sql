-- Changes captured into the hub outbox per time bucket, in rows.
SELECT (floor(extract(epoch FROM started_at) / $3::double precision) * $3::double precision)::bigint AS bucket,
       sum(row_count)::bigint AS rows
FROM hs_txn
WHERE started_at >= $1
  AND started_at <= $2
  AND commit_no IS NOT NULL
GROUP BY 1
ORDER BY 1
