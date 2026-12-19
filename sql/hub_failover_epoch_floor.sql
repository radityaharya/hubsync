-- Hub-wide lower bound for the epoch of every new batch (hs_meta.epoch_floor),
-- raised above every epoch handed out so far. Returns the new floor.
INSERT INTO hs_meta (key, value)
VALUES ('epoch_floor', hs_next_epoch((SELECT coalesce(max(epoch), 0) FROM hs_cursor))::text)
ON CONFLICT (key) DO UPDATE
   SET value = hs_next_epoch(greatest(hs_meta.value::bigint,
                                      (SELECT coalesce(max(epoch), 0) FROM hs_cursor)))::text
RETURNING value::bigint
