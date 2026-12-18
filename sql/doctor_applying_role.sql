SELECT coalesce((SELECT value FROM hs_meta WHERE key = 'applying_role'), '')
