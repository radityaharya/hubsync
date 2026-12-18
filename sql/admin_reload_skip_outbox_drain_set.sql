-- Per-node override consumed by /v1/hello and deleted when a load finishes.
INSERT INTO hs_meta (key, value)
VALUES ('reload_skip_outbox_drain:' || $1, '1')
ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
