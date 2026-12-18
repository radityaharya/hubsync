SELECT n.node_id, c.channel, COALESCE(cur.acked_no, 0)::bigint AS acked_no
FROM hs_node n
CROSS JOIN (SELECT DISTINCT channel FROM hs_txn WHERE day = $1::date) c
LEFT JOIN hs_cursor cur ON cur.peer = n.node_id AND cur.channel = c.channel
WHERE n.node_group = 'store'
  AND (
    n.status = 'active'
    OR (
      n.status IN ('disabled', 'blocked')
      AND COALESCE(n.last_seen, n.created_at) >= $2
    )
  )
  AND n.node_id <> COALESCE(current_setting('hubsync.node_id', true), '')
ORDER BY c.channel, acked_no, n.node_id
