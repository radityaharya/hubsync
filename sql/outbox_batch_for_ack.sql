SELECT peer, channel, to_no, status
FROM hs_batch
WHERE batch_id = $1
FOR UPDATE
