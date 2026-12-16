UPDATE hs_batch
SET status = 'ready', attempts = 0, last_error = NULL
WHERE batch_id = $1 AND status = 'failed'
