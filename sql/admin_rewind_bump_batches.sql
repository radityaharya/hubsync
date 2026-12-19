-- Unacked batches to $1 are re-served unchanged, so they take the new epoch.
UPDATE hs_batch
   SET epoch = $2
 WHERE peer = $1
   AND status IN ('ready', 'sent', 'failed')
   AND epoch < $2
