INSERT INTO hs_meta (key, value)
VALUES ('config_version', '1')
ON CONFLICT (key) DO UPDATE
SET value = ((hs_meta.value)::bigint + 1)::text
RETURNING value::bigint
