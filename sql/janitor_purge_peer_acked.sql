SELECT n.node_id, c.channel, COALESCE(cur.acked_no, 0)::bigint AS acked_no
FROM hs_node n
CROSS JOIN (SELECT DISTINCT channel FROM hs_txn WHERE day = $1::date) c
LEFT JOIN hs_cursor cur ON cur.peer = n.node_id AND cur.channel = c.channel
WHERE n.node_group = 'store'
  AND n.status IN ('active', 'disabled', 'blocked')
  AND n.node_id <> COALESCE(current_setting('hubsync.node_id', true), '')
ORDER BY c.channel, acked_no, n.node_id
