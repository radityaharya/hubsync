-- Peers whose cursor must have passed a deletion before its tombstone may be
-- hard-deleted. Same floor as the janitor purge (janitor_purge_peer_acked.sql):
-- active, disabled (paused) and blocked store nodes still expect incremental
-- delivery; needs_load and loading nodes will take a fresh snapshot instead.
SELECT n.node_id, coalesce(c.acked_no, 0)::bigint AS acked_no
  FROM hs_node n
  LEFT JOIN hs_cursor c ON c.peer = n.node_id AND c.channel = $1
 WHERE n.node_group = 'store'
   AND n.status IN ('active', 'disabled', 'blocked')
   AND n.node_id <> $2
 ORDER BY n.node_id
