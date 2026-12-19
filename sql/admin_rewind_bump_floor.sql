-- A rewind makes every later batch to $1 start a new epoch, including for a
-- channel that has no hs_cursor row yet. Returns the new per-peer floor, above
-- every epoch the sender has handed to $1 so far: its cursors (already bumped by
-- admin_rewind_bump_epoch.sql), its batches whatever their status, and both
-- floors. hs_next_epoch is clock based, so without the maximum an epoch set
-- ahead of the clock (a clock stepped back, a failover floor) would leave the
-- floor at or below an open batch and the receiver would refuse it.
INSERT INTO hs_meta (key, value)
VALUES ('epoch_floor:' || $1::text,
        hs_next_epoch(greatest(
          (SELECT coalesce(max(epoch), 0) FROM hs_cursor WHERE peer = $1),
          (SELECT coalesce(max(epoch), 0) FROM hs_batch  WHERE peer = $1),
          (SELECT coalesce(max(value::bigint), 0) FROM hs_meta WHERE key = 'epoch_floor'))::bigint)::text)
ON CONFLICT (key) DO UPDATE
   SET value = hs_next_epoch(greatest(
          hs_meta.value::bigint,
          (SELECT coalesce(max(epoch), 0) FROM hs_cursor WHERE peer = $1),
          (SELECT coalesce(max(epoch), 0) FROM hs_batch  WHERE peer = $1),
          (SELECT coalesce(max(value::bigint), 0) FROM hs_meta WHERE key = 'epoch_floor')))::text
RETURNING value::bigint
