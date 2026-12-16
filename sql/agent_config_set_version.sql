INSERT INTO hs_meta (key, value)
VALUES ('config_version', $1::bigint::text)
ON CONFLICT (key) DO UPDATE
SET value = EXCLUDED.value
