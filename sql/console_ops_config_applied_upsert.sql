INSERT INTO hs_meta (key, value)
VALUES ('config_applied_by', $1), ('config_applied_at', $2)
ON CONFLICT (key) DO UPDATE
SET value = EXCLUDED.value
