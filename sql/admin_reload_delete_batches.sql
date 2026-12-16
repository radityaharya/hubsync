DELETE FROM hs_batch
 WHERE peer = $1
   AND status IN ('ready', 'sent', 'failed')
