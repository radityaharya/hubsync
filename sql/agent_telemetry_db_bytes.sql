-- Database size for the connection's current database.
SELECT pg_database_size(current_database())::bigint
