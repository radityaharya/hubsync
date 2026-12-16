-- Captured rows and transactions not yet acked by the peer from hs_txn
-- against hs_cursor.acked_no.
SELECT coalesce(sum(t.row_count), 0)::bigint AS backlog_rows,
       COUNT(t.commit_no)::bigint AS backlog_txns
FROM hs_txn t
LEFT JOIN hs_cursor c
  ON c.peer = $1
 AND c.channel = t.channel
WHERE t.commit_no IS NOT NULL
  AND t.commit_no > coalesce(c.acked_no, 0)
