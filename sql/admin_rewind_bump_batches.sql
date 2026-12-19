-- Unacked batches to $1 are re-served unchanged, so they take the new epoch.
-- A failed one was refused under the old epoch (the position guard), so the new
-- epoch is the fix: it goes back to ready with its attempts cleared, or it would
-- stay blocked until a separate `admin batch retry`.
UPDATE hs_batch
   SET epoch = $2,
       attempts = CASE WHEN status = 'failed' THEN 0 ELSE attempts END,
       last_error = CASE WHEN status = 'failed' THEN NULL ELSE last_error END,
       status = CASE WHEN status = 'failed' THEN 'ready' ELSE status END
 WHERE peer = $1
   AND status IN ('ready', 'sent', 'failed')
   AND epoch < $2
