-- Changes per channel per hour from committed hs_txn rows in a window.
SELECT channel,
       date_trunc('hour', started_at) AS bucket,
       sum(row_count)::bigint AS rows
FROM hs_txn
WHERE started_at >= $1
  AND started_at <= $2
  AND commit_no IS NOT NULL
GROUP BY channel, date_trunc('hour', started_at)
ORDER BY channel, bucket
