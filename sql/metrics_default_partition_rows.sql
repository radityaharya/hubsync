-- Rows held in the DEFAULT partitions of hs_txn and hs_outbox; must be 0.
SELECT ((SELECT count(*) FROM hs_txn_default) + (SELECT count(*) FROM hs_outbox_default))::bigint
