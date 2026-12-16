SELECT node_id
  FROM hs_node
 WHERE node_id <> 'hub'
   AND status = 'active'
 ORDER BY node_id
