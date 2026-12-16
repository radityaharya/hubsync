-- Same peer lag definition as metrics_peer_lag.sql, for every store node
-- (including blocked or disabled ones) and without the metrics series cap.
WITH peers AS (
  SELECT node_id
  FROM hs_node
  WHERE node_group = 'store'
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
       COALESCE(
         GREATEST(
           EXTRACT(EPOCH FROM ($1::timestamptz - t.started_at)),
           0
         ),
         0
       )::double precision AS lag_seconds
FROM grid g
LEFT JOIN hs_cursor c
  ON c.peer = g.peer
 AND c.channel = g.channel
LEFT JOIN LATERAL (
  SELECT t.started_at
  FROM hs_txn t
  WHERE t.channel = g.channel
    AND t.commit_no IS NOT NULL
    AND t.commit_no > COALESCE(c.acked_no, 0)
  ORDER BY t.commit_no ASC
  LIMIT 1
) t ON true
ORDER BY g.peer, g.channel
