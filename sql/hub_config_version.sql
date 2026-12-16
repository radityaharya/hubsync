SELECT COALESCE((SELECT value FROM hs_meta WHERE key = 'config_version'), '0')
