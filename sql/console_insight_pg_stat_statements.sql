-- Slowest normalised statements in the current database; pg_stat_statements
-- replaces literals with placeholders. Only queried when the extension exists.
SELECT query,
       calls,
       mean_exec_time,
       total_exec_time
FROM pg_stat_statements
WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
ORDER BY total_exec_time DESC, calls DESC
LIMIT 10
