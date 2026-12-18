WITH updated AS (
  UPDATE hs_node
     SET last_seen = $1,
         schema_version = $2,
         status = CASE WHEN status = 'needs_load' THEN 'loading' ELSE status END
   WHERE node_id = $3
     AND status IN ('needs_load', 'loading', 'active')
  RETURNING status
)
SELECT status,
       COALESCE((SELECT value FROM hs_meta WHERE key = 'config_version'), '0'),
       EXISTS (
         SELECT 1 FROM hs_meta
          WHERE key = 'reload_skip_outbox_drain:' || $3::text
       )
  FROM updated
