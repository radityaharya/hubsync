-- Node status UPDATE for /v1/hello. Config version and the skip-drain
-- override are read by hub_hello_state.sql after this statement, so under
-- READ COMMITTED a concurrent reload's cleared override is visible.
UPDATE hs_node
   SET last_seen = $1,
       schema_version = $2,
       status = CASE WHEN status = 'needs_load' THEN 'loading' ELSE status END
 WHERE node_id = $3
   AND status IN ('needs_load', 'loading', 'active')
RETURNING status
