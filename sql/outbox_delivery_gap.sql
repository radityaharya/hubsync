WITH cur AS (
  SELECT COALESCE(
           (SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = $2), 0
         )::bigint AS acked_no,
         EXISTS (SELECT 1 FROM hs_cursor WHERE peer = $1 AND channel = $2) AS has_cursor
),
ret AS (
  -- commit numbers are global across channels, so the oldest retained one
  -- over all channels is the purge boundary when no watermark exists
  SELECT min(commit_no)::bigint AS oldest_commit_no
    FROM hs_txn
   WHERE commit_no IS NOT NULL
),
meta AS (
  SELECT EXISTS (SELECT 1 FROM hs_meta WHERE key = 'purge_watermark') AS purge_seen,
         COALESCE(
           (SELECT value::bigint FROM hs_meta
             WHERE key = 'purge_watermark:' || $2
               AND value ~ '^[0-9]+$'),
           0
         )::bigint AS purged_through
)
SELECT cur.acked_no, cur.has_cursor, ret.oldest_commit_no,
       meta.purge_seen, meta.purged_through
FROM cur CROSS JOIN ret CROSS JOIN meta
