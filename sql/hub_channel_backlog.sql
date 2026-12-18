-- Rows waiting in the hub outbox for active store peers on one channel:
-- hs_txn.row_count of committed transactions above each peer's acked_no,
-- summed the same way as metrics_peer_backlog.sql for that channel.
WITH peers AS (
  SELECT node_id
  FROM hs_node
  WHERE node_group = 'store'
    AND status = 'active'
)
SELECT COALESCE(SUM(t.row_count), 0)::bigint
FROM peers p
LEFT JOIN hs_cursor c
  ON c.peer = p.node_id
 AND c.channel = $1
LEFT JOIN hs_txn t
  ON t.channel = $1
 AND t.commit_no IS NOT NULL
 AND t.commit_no > COALESCE(c.acked_no, 0)
