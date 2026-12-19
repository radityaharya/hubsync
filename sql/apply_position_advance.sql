-- Receiver position guard: record the batch as the new position, or touch no
-- row when the batch is stale (a lower epoch, or the same epoch starting before
-- the range already applied). $1 peer, $2 channel, $3 epoch, $4 from_no,
-- $5 to_no, $6 batch_id. Zero rows affected means the batch is rejected.
INSERT INTO hs_peer_position (peer, channel, epoch, applied_to_no, last_batch_id, updated_at)
VALUES ($1, $2, $3, $5, $6, now())
ON CONFLICT (peer, channel) DO UPDATE
   SET epoch = EXCLUDED.epoch,
       applied_to_no = EXCLUDED.applied_to_no,
       last_batch_id = EXCLUDED.last_batch_id,
       updated_at = EXCLUDED.updated_at
 WHERE hs_peer_position.epoch < EXCLUDED.epoch
    OR (hs_peer_position.epoch = EXCLUDED.epoch AND hs_peer_position.applied_to_no <= $4)
