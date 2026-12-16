SELECT channel, peer, from_no, to_no, txn_count, status, created_at
  FROM hs_batch
 WHERE batch_id = $1::uuid
