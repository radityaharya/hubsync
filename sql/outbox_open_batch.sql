SELECT batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts, epoch
FROM hs_batch
WHERE peer = $1 AND channel = $2
  AND status IN ('ready', 'sent', 'failed')
