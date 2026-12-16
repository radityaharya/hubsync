INSERT INTO hs_node (node_id, node_group, token_hash, status)
VALUES ($1, $2, $3, $4)
ON CONFLICT (node_id) DO NOTHING
