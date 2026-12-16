-- Age in seconds of the oldest non-idle transaction in this database, 0 when
-- none is open.
SELECT coalesce(MAX(GREATEST(EXTRACT(EPOCH FROM ($1::timestamptz - xact_start)), 0)), 0)::bigint
FROM pg_stat_activity
WHERE state <> 'idle'
  AND datname = current_database()
  AND xact_start IS NOT NULL
