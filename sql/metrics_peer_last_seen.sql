-- Last successful /hello per store node, as Unix seconds.
SELECT node_id,
       EXTRACT(EPOCH FROM last_seen)::double precision
FROM hs_node
WHERE node_group = 'store'
  AND last_seen IS NOT NULL
ORDER BY node_id
LIMIT 2001
