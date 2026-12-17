-- Router refresh in one round trip: config_version (repeated on every row)
-- and every node's group. When hs_node is empty a single row with NULL
-- node_id still carries config_version.
SELECT v.config_version, n.node_id, n.node_group
FROM (SELECT coalesce((SELECT value::bigint FROM hs_meta WHERE key = 'config_version'), 0) AS config_version) v
LEFT JOIN hs_node n ON true
ORDER BY n.node_id
