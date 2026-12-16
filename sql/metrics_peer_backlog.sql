-- Rows waiting for each active peer, per channel: hs_txn.row_count of
-- committed transactions above the peer's acked_no.
WITH peers AS (
  SELECT node_id
  FROM hs_node
  WHERE node_group = 'store'
    AND status = 'active'
),
channels AS (
  SELECT channel FROM hs_channel
  UNION
  SELECT DISTINCT channel FROM hs_cursor
),
grid AS (
  SELECT p.node_id AS peer, ch.channel
  FROM peers p CROSS JOIN channels ch
)
SELECT g.peer,
       g.channel,
       coalesce(sum(t.row_count), 0)::bigint AS backlog_rows
FROM grid g
LEFT JOIN hs_cursor c ON c.peer = g.peer AND c.channel = g.channel
LEFT JOIN hs_txn t
  ON t.channel = g.channel
 AND t.commit_no IS NOT NULL
 AND t.commit_no > coalesce(c.acked_no, 0)
GROUP BY g.peer, g.channel
ORDER BY g.peer, g.channel
LIMIT 2001
