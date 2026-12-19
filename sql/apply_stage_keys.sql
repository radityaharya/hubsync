-- Every distinct (table, key) found in the pk and row_data objects of the staged
-- rows, in one scan. The caller compares them with each table's local columns.
-- Non-object values contribute nothing here; apply_stage_profile.sql flags them.
SELECT DISTINCT table_name, k
  FROM (
    SELECT table_name,
           jsonb_object_keys(CASE WHEN jsonb_typeof(pk) = 'object' THEN pk ELSE '{}'::jsonb END) AS k
      FROM hs_stage
    UNION ALL
    SELECT table_name,
           jsonb_object_keys(CASE WHEN jsonb_typeof(row_data) = 'object' THEN row_data ELSE '{}'::jsonb END)
      FROM hs_stage
  ) keys
