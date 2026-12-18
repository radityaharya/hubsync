SELECT n.node_id, coalesce(c.acked_no, 0)::bigint AS acked_no
  FROM hs_node n
  LEFT JOIN hs_cursor c ON c.peer = n.node_id AND c.channel = $1
 WHERE n.node_group = 'store'
   AND n.status <> 'disabled'
   AND n.node_id <> $2
 ORDER BY n.node_id
