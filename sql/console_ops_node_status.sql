UPDATE hs_node
   SET status = $2
 WHERE node_id = $1
