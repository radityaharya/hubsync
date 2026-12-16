SELECT coalesce(
         nullif(current_setting('hubsync.node_id', true), ''),
         (SELECT value FROM hs_meta WHERE key = 'node_id'),
         ''
       ) AS local_node,
       EXISTS (SELECT 1 FROM hs_node WHERE node_id = 'hub' AND node_group = 'hub') AS has_hub_node,
       EXISTS (SELECT 1 FROM hs_cursor WHERE peer = 'hub') AS has_hub_cursor
