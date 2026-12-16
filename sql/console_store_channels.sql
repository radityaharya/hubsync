SELECT channel, priority, max_rows, max_bytes, reserved_workers, enabled
FROM hs_channel
ORDER BY priority, channel
