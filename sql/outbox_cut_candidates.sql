-- Batch cut in one round trip: the peer's acked cursor, the channel's
-- max_rows (NULL when the channel has no hs_channel row) and the candidate
-- transactions after the cursor with their running row total.
-- $1 peer, $2 channel. Every output row repeats acked_no and max_rows; when
-- there is no candidate a single row with NULL commit_no is returned so the
-- caller still learns acked_no.
WITH cur AS (
  SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = $2), 0) AS acked_no
),
ch AS (
  SELECT (SELECT max_rows FROM hs_channel WHERE channel = $2)::bigint AS max_rows
),
cand AS (
  SELECT t.commit_no, sum(t.row_count) OVER (ORDER BY t.commit_no) AS rows_so_far
  FROM hs_txn t, cur
  WHERE t.channel = $2 AND t.commit_no > cur.acked_no AND t.commit_no IS NOT NULL
  ORDER BY t.commit_no
  LIMIT 10000
)
SELECT cur.acked_no, ch.max_rows, cand.commit_no, cand.rows_so_far
FROM cur CROSS JOIN ch LEFT JOIN cand ON true
ORDER BY cand.commit_no
