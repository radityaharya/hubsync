-- +goose Up
-- Indexes the hot control-plane queries were missing, and autovacuum settings
-- for the tables that churn.
--
-- hs_txn (commit_no): the batch cut, the delivery gap check and the ack check
-- all read min(commit_no) over every channel. The only index led with channel,
-- so each call scanned every retained partition. With this index the planner
-- answers it with one index probe per partition (MergeAppend, LIMIT 1).
--
-- hs_applied_batch (applied_at) and hs_batch (acked_at) back the janitor's
-- chunked purge, which filters and orders on those columns; without them each
-- 10,000-row chunk was a full scan plus a sort, so a large backlog cost
-- quadratic time.
--
-- hs_batch rows are updated three or four times (ready, sent, acked, failed)
-- before the purge deletes them, and hs_applied_batch is insert then delete at
-- the retention horizon. The default 20% scale factor lets dead tuples pile up
-- to a fifth of the table before autovacuum starts.
CREATE INDEX hs_txn_commit_no_idx ON hs_txn (commit_no);
CREATE INDEX hs_applied_batch_applied_at_idx ON hs_applied_batch (applied_at);
CREATE INDEX hs_batch_acked_at_idx ON hs_batch (acked_at) WHERE status = 'acked';

ALTER TABLE hs_batch SET (
  autovacuum_vacuum_scale_factor = 0.01,
  autovacuum_vacuum_threshold = 1000,
  autovacuum_analyze_scale_factor = 0.02
);
ALTER TABLE hs_applied_batch SET (
  autovacuum_vacuum_scale_factor = 0.01,
  autovacuum_vacuum_threshold = 1000,
  autovacuum_analyze_scale_factor = 0.02
);

-- +goose Down
ALTER TABLE hs_applied_batch RESET (
  autovacuum_vacuum_scale_factor,
  autovacuum_vacuum_threshold,
  autovacuum_analyze_scale_factor
);
ALTER TABLE hs_batch RESET (
  autovacuum_vacuum_scale_factor,
  autovacuum_vacuum_threshold,
  autovacuum_analyze_scale_factor
);
DROP INDEX IF EXISTS hs_batch_acked_at_idx;
DROP INDEX IF EXISTS hs_applied_batch_applied_at_idx;
DROP INDEX IF EXISTS hs_txn_commit_no_idx;
