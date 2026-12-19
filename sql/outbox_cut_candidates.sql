-- Batch cut in one round trip: the peer's acked cursor, the channel's
-- max_rows (NULL when the channel has no hs_channel row), the gap-check
-- inputs (oldest retained commit_no and purge watermark), and the candidate
-- transactions after the cursor with their running row total.
-- $1 peer, $2 channel. Every output row repeats the cursor, max_rows and gap
-- inputs; when there is no candidate a single row with NULL commit_no is
-- returned so the caller still learns them.
WITH cur AS (
  SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = $2), 0) AS acked_no,
         EXISTS (SELECT 1 FROM hs_cursor WHERE peer = $1 AND channel = $2) AS has_cursor
),
ch AS (
  SELECT (SELECT max_rows FROM hs_channel WHERE channel = $2)::bigint AS max_rows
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
             WHERE key = 'purge_watermark:' || $2
               AND value ~ '^[0-9]+$'),
           0
         )::bigint AS purged_through
),
cand AS (
  SELECT t.commit_no, sum(t.row_count) OVER (ORDER BY t.commit_no) AS rows_so_far
  FROM hs_txn t, cur
  WHERE t.channel = $2 AND t.commit_no > cur.acked_no AND t.commit_no IS NOT NULL
  ORDER BY t.commit_no
  LIMIT 10000
)
SELECT cur.acked_no, ch.max_rows,
       ret.oldest_commit_no, cur.has_cursor, meta.purge_seen, meta.purged_through,
       cand.commit_no, cand.rows_so_far
FROM cur CROSS JOIN ch CROSS JOIN ret CROSS JOIN meta LEFT JOIN cand ON true
ORDER BY cand.commit_no
