-- Store nodes whose last push was rejected (hs_meta key push_error:<node_id>).
-- Join hs_node so a leftover record for a removed node is not exported.
SELECT n.node_id
FROM hs_meta m
JOIN hs_node n ON m.key = 'push_error:' || n.node_id
WHERE n.node_group = 'store'
ORDER BY n.node_id
LIMIT 2001
