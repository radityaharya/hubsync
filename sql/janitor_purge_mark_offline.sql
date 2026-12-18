UPDATE hs_node
SET status = 'needs_load'
WHERE node_group = 'store'
  AND status <> 'needs_load'
  AND status <> 'decommissioned'
  AND node_id <> COALESCE(current_setting('hubsync.node_id', true), '')
  AND (
    (last_seen IS NOT NULL AND last_seen < $1)
    OR (last_seen IS NULL AND created_at < $1)
  )
RETURNING node_id
