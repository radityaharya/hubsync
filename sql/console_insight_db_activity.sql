-- Connections to this database, the server connection limit, and sessions
-- currently waiting on a heavyweight lock.
SELECT (SELECT count(*) FROM pg_stat_activity WHERE datname = current_database())::int,
       current_setting('max_connections')::int,
       (SELECT count(*) FROM pg_stat_activity
         WHERE datname = current_database() AND wait_event_type = 'Lock')::int
