INSERT INTO hs_route (table_name, from_group, to_group, filter_expr, lww, enabled)
VALUES ($1, $2, $3, NULLIF($4, ''), $5, $6)
ON CONFLICT (table_name, from_group, to_group) DO UPDATE
SET filter_expr = EXCLUDED.filter_expr,
    lww = EXCLUDED.lww,
    enabled = EXCLUDED.enabled
