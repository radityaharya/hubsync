-- Per-node metadata JSON values (zone labels for conflicts).
SELECT key, value
FROM hs_meta
WHERE key LIKE 'node_meta:%'
ORDER BY key
