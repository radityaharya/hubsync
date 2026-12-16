SELECT peer, channel, from_no, to_no, row_count, status
FROM hs_batch
WHERE batch_id = $1
FOR UPDATE
