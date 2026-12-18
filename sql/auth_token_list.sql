SELECT n.node_id,
       n.created_at,
       COALESCE(r.value, ''),
       COALESCE(u.value, '')
  FROM hs_node n
  LEFT JOIN hs_meta r ON r.key = 'token_rotated:' || n.node_id
  LEFT JOIN hs_meta u ON u.key = 'token_last_used:' || n.node_id
 WHERE n.node_group = 'store'
   AND n.token_hash IS NOT NULL
 ORDER BY n.node_id
