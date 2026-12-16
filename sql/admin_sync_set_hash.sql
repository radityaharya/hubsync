INSERT INTO hs_meta (key, value)
VALUES ('config_hash', $1)
ON CONFLICT (key) DO UPDATE
SET value = EXCLUDED.value
