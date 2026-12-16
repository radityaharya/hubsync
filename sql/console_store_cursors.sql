SELECT c.peer, c.channel, c.acked_no, c.updated_at
FROM hs_cursor c
JOIN hs_node n ON n.node_id = c.peer AND n.node_group = 'store'
ORDER BY c.peer, c.channel
