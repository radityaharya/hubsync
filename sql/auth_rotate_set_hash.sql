UPDATE hs_node
   SET token_hash = $2
 WHERE node_id = $1
