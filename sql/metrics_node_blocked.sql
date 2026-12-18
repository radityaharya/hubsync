-- Store nodes currently blocked (status = 'blocked'), one row per node.
SELECT node_id
FROM hs_node
WHERE node_group = 'store'
  AND status = 'blocked'
ORDER BY node_id
LIMIT 2001
