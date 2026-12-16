SELECT batch_id::text, peer, channel, status, from_no, to_no
  FROM hs_batch
 WHERE status IN ('ready', 'sent', 'failed')
 ORDER BY peer, channel, batch_id
