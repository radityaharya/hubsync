UPDATE hs_node
   SET status = 'needs_load'
 WHERE node_id = $1
