INSERT INTO hs_channel (channel, priority, max_rows, max_bytes, reserved_workers, enabled)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (channel) DO UPDATE
SET priority = EXCLUDED.priority,
    max_rows = EXCLUDED.max_rows,
    max_bytes = EXCLUDED.max_bytes,
    reserved_workers = EXCLUDED.reserved_workers,
    enabled = EXCLUDED.enabled
