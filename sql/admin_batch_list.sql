SELECT batch_id, peer, channel, from_no, to_no, txn_count, row_count,
       status, attempts, last_error, created_at, acked_at
FROM hs_batch
WHERE ($1 = '' OR status = $1)
  AND ($2 = '' OR peer = $2)
  AND ($3 = '' OR channel = $3)
ORDER BY created_at DESC, batch_id DESC
LIMIT $4
