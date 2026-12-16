WITH updated AS (
  UPDATE hs_node
     SET last_seen = $1, schema_version = $2
   WHERE node_id = $3
  RETURNING status
)
SELECT status,
       COALESCE((SELECT value FROM hs_meta WHERE key = 'config_version'), '0')
  FROM updated
