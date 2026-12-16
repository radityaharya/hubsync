-- Hub database cache hit counters for the current database.
SELECT coalesce(blks_hit, 0)::bigint,
       coalesce(blks_read, 0)::bigint
FROM pg_stat_database
WHERE datname = current_database()
