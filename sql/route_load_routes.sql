SELECT table_name, from_group, to_group, coalesce(filter_expr, ''), lww
  FROM hs_route
 WHERE enabled
 ORDER BY table_name, from_group, to_group
