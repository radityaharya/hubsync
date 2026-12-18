INSERT INTO hs_meta (key, value)
VALUES ($1, $2)
ON CONFLICT (key) DO UPDATE
SET value = CASE
  WHEN hs_meta.value ~ '^[0-9]+$' AND EXCLUDED.value ~ '^[0-9]+$'
    THEN GREATEST(hs_meta.value::bigint, EXCLUDED.value::bigint)::text
  ELSE EXCLUDED.value
END
