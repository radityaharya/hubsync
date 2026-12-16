-- Seconds covered by the cumulative pg_stat_user_tables counters: since the
-- last statistics reset of this database, else since the server started.
SELECT greatest(extract(epoch FROM now() - coalesce(
         (SELECT stats_reset FROM pg_stat_database WHERE datname = current_database()),
         pg_postmaster_start_time())), 1)::bigint
