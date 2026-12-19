UPDATE hs_node
SET status = 'needs_load'
WHERE node_id = $1
  AND node_group = 'store'
  AND status IN ('active', 'loading')
