SELECT n.node_id,
       n.status,
       n.schema_version,
       n.last_seen,
       n.created_at,
       COALESCE(nm.value, ''),
       COALESCE(av.value, '')
FROM hs_node n
LEFT JOIN hs_meta nm ON nm.key = 'node_meta:' || n.node_id
LEFT JOIN hs_meta av ON av.key = 'agent_version:' || n.node_id
WHERE n.node_group = 'store'
ORDER BY n.node_id
