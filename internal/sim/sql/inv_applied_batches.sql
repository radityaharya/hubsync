SELECT peer, batch_id::text, applied_at
  FROM hs_applied_batch
 ORDER BY applied_at, batch_id
