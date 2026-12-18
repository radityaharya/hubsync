-- Latest per-channel store-to-hub lag reported by each active store in
-- /v1/hello telemetry, stored under hs_meta key telemetry:<node_id>.
-- The collector parses the JSON value and skips malformed or oversized rows;
-- the octet_length cap matches the hub's 4 KiB write bound.
SELECT m.key, m.value
FROM hs_meta m
JOIN hs_node n ON m.key = 'telemetry:' || n.node_id
WHERE n.node_group = 'store'
  AND n.status = 'active'
  AND octet_length(m.value) <= 4096
ORDER BY m.key
LIMIT 2001
