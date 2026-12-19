-- True when goose_db_version exists in the search path. Reading the migration
-- version must not create the table (admin migrate status and doctor are
-- read-only, and goose's provider creates and seeds it on an unmigrated
-- database, which fails on read-only roles and standbys).
SELECT to_regclass('goose_db_version') IS NOT NULL
