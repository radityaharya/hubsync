SELECT node_group, status
  FROM hs_node
 WHERE node_id = $1
   FOR UPDATE
