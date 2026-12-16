SELECT r.table_name, COALESCE(r.filter_expr, '')
  FROM hs_route r
 WHERE r.enabled
   AND r.from_group = 'hub'
   AND r.to_group = $1
 ORDER BY r.table_name
