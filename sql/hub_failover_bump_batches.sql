-- Unacked batches are re-served unchanged, so they carry the new epoch too.
-- $1 the new epoch floor.
UPDATE hs_batch
   SET epoch = $1
 WHERE status IN ('ready', 'sent', 'failed')
   AND epoch < $1
