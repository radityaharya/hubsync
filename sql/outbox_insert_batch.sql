INSERT INTO hs_batch
  (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts, created_at)
VALUES
  ($1, $2, $3, $4, $5, $6, $7, 'ready', 0, $8)
