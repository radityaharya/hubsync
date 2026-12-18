SELECT count(*)::bigint
  FROM hs_stage s
  JOIN hs_table t ON t.table_name = s.table_name
 CROSS JOIN (
   SELECT coalesce(
     (SELECT owner_id FROM hs_node WHERE node_id = $1),
     $1
   ) AS owner_id
 ) me
 WHERE t.owner_key IS NOT NULL
   AND t.owner_key <> ''
   AND (
     (s.row_data ->> t.owner_key) IS DISTINCT FROM me.owner_id
     OR (s.pk ->> t.owner_key) IS DISTINCT FROM me.owner_id
   )
