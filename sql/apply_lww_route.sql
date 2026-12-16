SELECT EXISTS (
  SELECT 1
    FROM hs_route
   WHERE table_name = $1
     AND enabled
     AND lww
)
