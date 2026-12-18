WITH b AS (
  SELECT batch_id, peer, channel, to_no, status
    FROM hs_batch
   WHERE batch_id = $1
   FOR UPDATE
),
cur AS (
  SELECT COALESCE(
           (SELECT acked_no FROM hs_cursor WHERE peer = b.peer AND channel = b.channel), 0
         )::bigint AS acked_no,
         EXISTS (
           SELECT 1 FROM hs_cursor WHERE peer = b.peer AND channel = b.channel
         ) AS has_cursor
    FROM b
),
ret AS (
  SELECT min(t.commit_no) FILTER (WHERE t.channel = b.channel)::bigint AS oldest_commit_no,
         min(t.commit_no)::bigint AS oldest_commit_no_any
    FROM hs_txn t, b
   WHERE t.commit_no IS NOT NULL
),
meta AS (
  SELECT EXISTS (SELECT 1 FROM hs_meta WHERE key = 'purge_watermark') AS purge_seen,
         COALESCE(
           (SELECT value::bigint FROM hs_meta
             WHERE key = 'purge_watermark:' || b.channel
               AND value ~ '^[0-9]+$'),
           0
         )::bigint AS purged_through
    FROM b
)
SELECT b.peer, b.channel, b.to_no, b.status,
       cur.acked_no, cur.has_cursor,
       ret.oldest_commit_no, ret.oldest_commit_no_any,
       meta.purge_seen, meta.purged_through
FROM b CROSS JOIN cur CROSS JOIN ret CROSS JOIN meta
