-- Run by the cut after it has inserted its batch: lock the cursor row so that a
-- rewind or reload that moves it waits for this transaction (and then deletes
-- the batch), or has already committed and shows here. Locks the batch before
-- the cursor, the order every other writer uses.
-- $1 peer, $2 channel. No row: the cursor does not exist.
SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = $2 FOR SHARE
