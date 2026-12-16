-- Age in seconds of the next unacked transaction for each active peer and
-- channel: now minus hs_txn.started_at of the lowest commit_no above the
-- peer's acked_no (0 when there is none). The ORDER BY commit_no LIMIT 1
-- probe uses the (channel, commit_no) index and avoids scanning the whole
-- unacked backlog. Commit order approximates start order, so this age is
-- within one long-running transaction of the true oldest unacked transaction,
-- which is what operators need for the lag alerts.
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
       coalesce(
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
    AND t.commit_no > coalesce(c.acked_no, 0)
  ORDER BY t.commit_no ASC
  LIMIT 1
) t ON true
ORDER BY g.peer, g.channel
LIMIT 2001
