WITH cur AS (
  SELECT COALESCE(
           (SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = $2), 0
         )::bigint AS acked_no,
         EXISTS (SELECT 1 FROM hs_cursor WHERE peer = $1 AND channel = $2) AS has_cursor
),
ret AS (
  -- Commit numbers are shared across channels; keep both the channel's own
  -- oldest retained commit_no and the global one for the fallback check.
  SELECT min(commit_no) FILTER (WHERE channel = $2)::bigint AS oldest_commit_no,
         min(commit_no)::bigint AS oldest_commit_no_any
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
       ret.oldest_commit_no_any, meta.purge_seen, meta.purged_through
FROM cur CROSS JOIN ret CROSS JOIN meta
