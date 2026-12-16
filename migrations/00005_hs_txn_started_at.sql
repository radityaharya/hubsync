-- +goose Up
-- F-002: transaction start time for the exact peer lag metric and rewind by
-- transaction time. now() is the transaction start timestamp, so rows inserted
-- by hs_register record when the capturing transaction started. PostgreSQL
-- propagates the column to every existing partition, including the DEFAULT
-- partition; future partitions inherit it. Existing rows receive the migration
-- time: that is newer than their real start, so lag for pre-migration rows
-- under-reports, and the janitor drops those partitions within days.
ALTER TABLE hs_txn ADD COLUMN started_at timestamptz NOT NULL DEFAULT now();

-- +goose Down
ALTER TABLE hs_txn DROP COLUMN started_at;
