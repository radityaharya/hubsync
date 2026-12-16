-- Hub schema and config versions for hubsync status.
SELECT key, value
FROM hs_meta
WHERE key IN ('schema_version', 'config_version')
