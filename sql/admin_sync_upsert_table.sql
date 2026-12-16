-- pk_cols is not part of sync.yaml; preserve an existing value on update and
-- seed an empty array on insert.
INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
VALUES ($1, $2, $3, '{}')
ON CONFLICT (table_name) DO UPDATE
SET channel = EXCLUDED.channel,
    capture_mode = EXCLUDED.capture_mode
