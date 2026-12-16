-- Keep hs_meta.schema_version equal to the goose version after every migrate
-- up/down (spec section 10 step 6). $1 is the goose version as text. Writes
-- only when the stored value differs, so a start with nothing to migrate does
-- not touch the row.
INSERT INTO hs_meta (key, value)
VALUES ('schema_version', $1)
ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
WHERE hs_meta.value IS DISTINCT FROM EXCLUDED.value
