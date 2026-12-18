INSERT INTO hs_meta (key, value)
VALUES ('node_id', $1), ('schema_version', $2), ('applying_role', current_user)
ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
