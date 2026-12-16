UPDATE hs_batch
SET status = 'acked', acked_at = $2
WHERE batch_id = $1 AND status = 'failed'
