DELETE FROM hs_route
 WHERE table_name = $1
   AND from_group = $2
   AND to_group = $3
