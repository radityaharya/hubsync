INSERT INTO hs_batch
  (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts, created_at, epoch)
VALUES
  ($1, $2, $3, $4, $5, $6, $7, 'ready', 0, $8,
   GREATEST(COALESCE((SELECT epoch FROM hs_cursor WHERE peer = $2 AND channel = $3), 1),
            COALESCE((SELECT max(value::bigint) FROM hs_meta
                       WHERE key IN ('epoch_floor', 'epoch_floor:' || $2::text)), 1)))
RETURNING epoch
