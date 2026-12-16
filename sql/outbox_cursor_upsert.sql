INSERT INTO hs_cursor (peer, channel, acked_no, updated_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT (peer, channel) DO UPDATE
SET acked_no = GREATEST(hs_cursor.acked_no, EXCLUDED.acked_no),
    updated_at = EXCLUDED.updated_at
