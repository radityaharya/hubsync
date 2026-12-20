-- Run by the cut after it has inserted its batch: lock the cursor row so that a
-- rewind or reload that moves it waits for this transaction (and then deletes
-- the batch), or has already committed and shows here. Locks the batch before
-- the cursor, the order every other writer uses.
-- $1 peer, $2 channel. Returns the cursor's acked_no (NULL when there is no
-- cursor row) and the epoch a batch cut now would carry, which the cut compares
-- with what it read before the insert: a rewind can move the epoch and leave
-- acked_no where it was.
WITH c AS (
  SELECT acked_no, epoch FROM hs_cursor WHERE peer = $1 AND channel = $2 FOR SHARE
)
SELECT (SELECT acked_no FROM c)::bigint,
       GREATEST(COALESCE((SELECT epoch FROM c), 1),
                COALESCE((SELECT max(value::bigint) FROM hs_meta
                           WHERE key IN ('epoch_floor', 'epoch_floor:' || $1::text)), 1))::bigint
