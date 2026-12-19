-- Highest applied goose migration version. A missing goose_db_version table
-- means 0 (db_migrations_table.sql checks it first).
SELECT coalesce(max(version_id), 0)::bigint
  FROM goose_db_version
