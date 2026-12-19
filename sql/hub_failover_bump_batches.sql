-- Unacked batches are re-served unchanged, so they carry the new epoch too.
-- A failed one was refused under the old epoch, so it goes back to ready with
-- its attempts cleared instead of staying blocked.
-- $1 the new epoch floor.
UPDATE hs_batch
   SET epoch = $1,
       attempts = CASE WHEN status = 'failed' THEN 0 ELSE attempts END,
       last_error = CASE WHEN status = 'failed' THEN NULL ELSE last_error END,
       status = CASE WHEN status = 'failed' THEN 'ready' ELSE status END
 WHERE status IN ('ready', 'sent', 'failed')
   AND epoch < $1
