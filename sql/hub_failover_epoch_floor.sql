-- Hub-wide lower bound for the epoch of every new batch (hs_meta.epoch_floor),
-- raised above every epoch handed out so far: cursors, batches of any peer and
-- status, and the per-peer floors a rewind left. Returns the new floor.
INSERT INTO hs_meta (key, value)
VALUES ('epoch_floor', hs_next_epoch(greatest(
          (SELECT coalesce(max(epoch), 0) FROM hs_cursor),
          (SELECT coalesce(max(epoch), 0) FROM hs_batch),
          (SELECT coalesce(max(value::bigint), 0) FROM hs_meta WHERE key LIKE 'epoch\_floor:%')))::text)
ON CONFLICT (key) DO UPDATE
   SET value = hs_next_epoch(greatest(hs_meta.value::bigint,
          (SELECT coalesce(max(epoch), 0) FROM hs_cursor),
          (SELECT coalesce(max(epoch), 0) FROM hs_batch),
          (SELECT coalesce(max(value::bigint), 0) FROM hs_meta WHERE key LIKE 'epoch\_floor:%')))::text
RETURNING value::bigint
