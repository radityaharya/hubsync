SELECT node_group
FROM hs_node
WHERE node_id = current_setting('hubsync.node_id', true)
