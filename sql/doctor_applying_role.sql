SELECT CASE
         WHEN to_regclass('public.hs_meta') IS NULL THEN ''
         ELSE coalesce((SELECT value FROM hs_meta WHERE key = 'applying_role'), '')
       END
