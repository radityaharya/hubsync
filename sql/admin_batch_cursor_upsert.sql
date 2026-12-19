INSERT INTO hs_cursor (peer, channel, acked_no, updated_at, epoch)
VALUES ($1, $2, $3, $4, hs_next_epoch(0))
ON CONFLICT (peer, channel) DO UPDATE
SET acked_no = GREATEST(hs_cursor.acked_no, EXCLUDED.acked_no),
    epoch = hs_next_epoch(hs_cursor.epoch),
    updated_at = EXCLUDED.updated_at
