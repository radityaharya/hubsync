-- Slowest normalised statements; pg_stat_statements replaces literals with
-- placeholders. Only queried when the extension exists.
SELECT query,
       calls,
       mean_exec_time,
       total_exec_time
FROM pg_stat_statements
ORDER BY total_exec_time DESC, calls DESC
LIMIT 10
