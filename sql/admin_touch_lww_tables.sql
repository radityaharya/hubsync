SELECT DISTINCT table_name
  FROM hs_route
 WHERE enabled AND lww
 ORDER BY table_name
