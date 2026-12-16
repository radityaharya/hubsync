SELECT table_name, from_group, to_group, coalesce(filter_expr, ''), lww, enabled
  FROM hs_route
 ORDER BY table_name, from_group, to_group
