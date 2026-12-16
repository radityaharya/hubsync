UPDATE hs_batch
SET attempts = attempts + 1,
    last_error = $2,
    status = 'failed'
WHERE batch_id = $1 AND status IN ('ready', 'sent', 'failed')
RETURNING attempts
