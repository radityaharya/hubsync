SELECT EXISTS (
  SELECT 1
    FROM pg_stat_activity
   WHERE xact_start IS NOT NULL
     AND pid <> pg_backend_pid()
     AND xact_start < $1
)
