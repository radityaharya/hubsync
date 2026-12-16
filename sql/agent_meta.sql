-- Agent hello reads its local schema_version and config_version.
SELECT key, value
FROM hs_meta
WHERE key IN ('schema_version', 'config_version');
