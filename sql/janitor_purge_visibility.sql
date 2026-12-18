SELECT (current_setting('is_superuser') = 'on'
        OR pg_has_role(current_user, 'pg_read_all_stats', 'member')) AS full_visibility,
       EXISTS (
         SELECT 1
           FROM pg_stat_activity a
          WHERE a.pid <> pg_backend_pid()
            AND a.usename IS NOT NULL
            AND a.usename <> current_user
            AND (a.datname IS NULL OR a.datname = current_database())
       ) AS other_users
