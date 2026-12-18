-- Tables to snapshot for a node group. A store initial load needs both
-- hub->store masters and store->store relayed tables (with the same filters
-- that live routing uses). When several routes match one table, any route
-- without a filter means all rows; otherwise the filters are ORed.
SELECT r.table_name,
       CASE
         WHEN bool_or(COALESCE(r.filter_expr, '') = '') THEN ''
         ELSE '(' || string_agg('(' || r.filter_expr || ')', ' OR ' ORDER BY r.from_group) || ')'
       END
  FROM hs_route r
 WHERE r.enabled
   AND (
     (r.from_group = 'hub' AND r.to_group = $1)
     OR (r.from_group = 'store' AND r.to_group = 'store' AND $1 = 'store')
   )
 GROUP BY r.table_name
 ORDER BY r.table_name
