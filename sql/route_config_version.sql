SELECT coalesce((SELECT value::bigint FROM hs_meta WHERE key = 'config_version'), 0)
