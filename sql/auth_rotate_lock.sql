SELECT node_group, token_hash
  FROM hs_node
 WHERE node_id = $1
   FOR UPDATE
