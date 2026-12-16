SELECT token_hash, status
  FROM hs_node
 WHERE node_id = $1
