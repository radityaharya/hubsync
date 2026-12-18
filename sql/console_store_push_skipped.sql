SELECT n.node_id, m.value
FROM hs_meta m
JOIN hs_node n ON m.key = 'push_skipped:' || n.node_id
ORDER BY n.node_id
