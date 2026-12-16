SELECT coalesce((SELECT value::bigint FROM hs_meta WHERE key = 'schema_version'), 0)
