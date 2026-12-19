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
  SELECT min(m.commit_no)::bigint AS oldest_commit_no  -- over all channels: numbers are global
    FROM (
      -- one index probe per distinct channel on (channel, commit_no), not a scan of every retained partition
      WITH RECURSIVE ch(channel) AS (
        (SELECT channel FROM hs_txn ORDER BY channel LIMIT 1)
        UNION ALL
        SELECT (SELECT t.channel FROM hs_txn t WHERE t.channel > ch.channel ORDER BY t.channel LIMIT 1)
          FROM ch WHERE ch.channel IS NOT NULL
      )
      SELECT (SELECT min(t.commit_no) FROM hs_txn t
               WHERE t.channel = ch.channel AND t.commit_no IS NOT NULL) AS commit_no
        FROM ch WHERE ch.channel IS NOT NULL
    ) m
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
       ret.oldest_commit_no, meta.purge_seen, meta.purged_through
FROM b CROSS JOIN cur CROSS JOIN ret CROSS JOIN meta
