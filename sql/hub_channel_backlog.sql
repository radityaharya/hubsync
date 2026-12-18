-- Rows waiting in the hub outbox for ONE active store peer on one channel:
-- hs_txn.row_count of committed transactions above that peer's acked_no,
-- matching one peer's slice of metrics_peer_backlog.sql. A slow or stuck
-- other peer must never be counted here.
SELECT COALESCE((
  SELECT SUM(t.row_count)
    FROM hs_node n
    LEFT JOIN hs_cursor c
      ON c.peer = n.node_id
     AND c.channel = $2
    LEFT JOIN hs_txn t
      ON t.channel = $2
     AND t.commit_no IS NOT NULL
     AND t.commit_no > COALESCE(c.acked_no, 0)
   WHERE n.node_id = $1
     AND n.node_group = 'store'
     AND n.status = 'active'
), 0)::bigint
