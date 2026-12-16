-- pk_cols is filled from the database catalog on every apply (not part of
-- sync.yaml); a table whose primary key changed gets the new value.
INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
VALUES ($1, $2, $3, $4)
ON CONFLICT (table_name) DO UPDATE
SET channel = EXCLUDED.channel,
    capture_mode = EXCLUDED.capture_mode,
    pk_cols = EXCLUDED.pk_cols
