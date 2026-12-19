-- A rewind makes every later batch to $1 start a new epoch, including for a
-- channel that has no hs_cursor row yet. Returns the new per-peer floor.
INSERT INTO hs_meta (key, value)
VALUES ('epoch_floor:' || $1::text, hs_next_epoch(0)::text)
ON CONFLICT (key) DO UPDATE
   SET value = hs_next_epoch(hs_meta.value::bigint)::text
RETURNING value::bigint
