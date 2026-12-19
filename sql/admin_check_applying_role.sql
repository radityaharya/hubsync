SELECT hs_applying(),
       current_user::text,
       coalesce((SELECT value FROM hs_meta WHERE key = 'applying_role'), '')
