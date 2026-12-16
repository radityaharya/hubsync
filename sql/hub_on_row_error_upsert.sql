-- Upsert hs_meta on_row_error and return the value that was stored before
-- (empty string when the key did not exist). $1 = new mode.
WITH old AS (
    SELECT value FROM hs_meta WHERE key = 'on_row_error'
), up AS (
    INSERT INTO hs_meta (key, value) VALUES ('on_row_error', $1)
    ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
    RETURNING value
)
SELECT coalesce((SELECT value FROM old), '') AS old_value,
       (SELECT value FROM up) AS new_value
