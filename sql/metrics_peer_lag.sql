-- Age in seconds of the oldest open batch (ready, sent or failed) for each
-- active peer and channel. hs_txn has no timestamp column (spec gap F-002);
-- the interim metric uses hs_batch.created_at because a batch is cut on every
-- pull. When backlog rows exist but no batch has been cut yet, lag is 0 and
-- under-reports until the next cut.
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
           EXTRACT(EPOCH FROM ($1::timestamptz - min(b.created_at))),
           0
         ),
         0
       )::double precision AS lag_seconds
FROM grid g
LEFT JOIN hs_batch b
  ON b.peer = g.peer
 AND b.channel = g.channel
 AND b.status IN ('ready', 'sent', 'failed')
GROUP BY g.peer, g.channel
ORDER BY g.peer, g.channel
LIMIT 2001
