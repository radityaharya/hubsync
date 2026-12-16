SELECT table_name, from_group, to_group, COALESCE(filter_expr, ''), lww, enabled
  FROM hs_route
 ORDER BY table_name, from_group, to_group
