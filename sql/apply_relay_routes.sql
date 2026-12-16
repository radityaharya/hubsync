SELECT from_group, to_group
  FROM hs_route
 WHERE table_name = $1
   AND enabled
 ORDER BY from_group, to_group
