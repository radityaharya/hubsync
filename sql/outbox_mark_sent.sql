UPDATE hs_batch
SET status = 'sent'
WHERE batch_id = $1 AND status IN ('ready', 'sent', 'failed')
