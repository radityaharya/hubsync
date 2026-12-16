-- Whether pg_stat_statements is installed in this database.
SELECT count(*)::int
FROM pg_extension
WHERE extname = 'pg_stat_statements'
