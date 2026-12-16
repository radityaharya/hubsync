SELECT t.table_name,
       coalesce(pg_get_userbyid(c.relowner), ''),
       count(r.route_id)::int AS enabled_routes,
       count(r.route_id) FILTER (WHERE r.from_group = 'hub' AND r.to_group = 'store')::int AS hub_to_store,
       count(r.route_id) FILTER (WHERE r.from_group = 'store' AND r.to_group = 'hub')::int AS store_to_hub
  FROM hs_table t
  LEFT JOIN pg_class c ON c.oid = to_regclass(t.table_name)
  LEFT JOIN hs_route r ON r.table_name = t.table_name AND r.enabled
 GROUP BY t.table_name, c.relowner
 ORDER BY t.table_name
