-- Peers whose cursor must have passed a deletion before its tombstone may be
-- hard-deleted. Mirrors janitor_purge_peer_acked.sql: active store nodes always
-- hold the floor; disabled (paused) and blocked nodes hold it only while they
-- are within max_outbox_age of last_seen (or created_at when last_seen is
-- NULL). needs_load and loading nodes take a fresh snapshot instead.
SELECT n.node_id, coalesce(c.acked_no, 0)::bigint AS acked_no
  FROM hs_node n
  LEFT JOIN hs_cursor c ON c.peer = n.node_id AND c.channel = $1
 WHERE n.node_group = 'store'
   AND (
     n.status = 'active'
     OR (
       n.status IN ('disabled', 'blocked')
       AND COALESCE(n.last_seen, n.created_at) >= $3::timestamptz
     )
   )
   AND n.node_id <> $2
 ORDER BY n.node_id
