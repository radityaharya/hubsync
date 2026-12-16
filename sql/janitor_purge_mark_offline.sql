UPDATE hs_node
SET status = 'needs_load'
WHERE status = 'active'
  AND node_group <> 'hub'
  AND node_id <> COALESCE(current_setting('hubsync.node_id', true), '')
  AND (
    (last_seen IS NOT NULL AND last_seen < $1)
    OR (last_seen IS NULL AND created_at < $1)
  )
RETURNING node_id
