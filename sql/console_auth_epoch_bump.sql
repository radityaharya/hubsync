INSERT INTO hs_meta (key, value)
VALUES ('console_session_epoch', '1')
ON CONFLICT (key) DO UPDATE
SET value = ((hs_meta.value)::bigint + 1)::text
RETURNING value
