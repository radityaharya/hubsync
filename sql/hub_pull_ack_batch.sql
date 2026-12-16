SELECT peer, channel, status, attempts
FROM hs_batch
WHERE batch_id = $1
