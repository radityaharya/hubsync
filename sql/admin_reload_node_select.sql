SELECT node_group
  FROM hs_node
 WHERE node_id = $1
   FOR UPDATE
