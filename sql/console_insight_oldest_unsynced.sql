-- Oldest unacked transaction on the hub: the earliest started_at among hs_txn
-- rows above the peer's acked_no for any existing channel, with the peer's
-- last_seen so callers can mark the spoke offline.
WITH peers AS (
  SELECT node_id, last_seen
  FROM hs_node
  WHERE node_group = 'store'
),
channels AS (
  SELECT channel FROM hs_channel
  UNION
  SELECT DISTINCT channel FROM hs_cursor
)
SELECT p.node_id, t.started_at, p.last_seen
FROM peers p
CROSS JOIN channels ch
LEFT JOIN hs_cursor c
  ON c.peer = p.node_id
 AND c.channel = ch.channel
JOIN LATERAL (
  SELECT t.started_at
  FROM hs_txn t
  WHERE t.channel = ch.channel
    AND t.commit_no IS NOT NULL
    AND t.commit_no > coalesce(c.acked_no, 0)
  ORDER BY t.commit_no ASC
  LIMIT 1
) t ON true
ORDER BY t.started_at ASC, p.node_id ASC
LIMIT 1
