SELECT coalesce(d.datname, '*') AS datname,
       coalesce(r.rolname, '*') AS rolname,
       split_part(cfg, '=', 2) AS value
  FROM pg_db_role_setting s
  LEFT JOIN pg_database d ON d.oid = s.setdatabase
  LEFT JOIN pg_roles r ON r.oid = s.setrole
  CROSS JOIN LATERAL unnest(s.setconfig) AS cfg
 WHERE split_part(cfg, '=', 1) = 'session_replication_role'
   AND split_part(cfg, '=', 2) <> 'origin'
   AND (s.setdatabase = 0
        OR s.setdatabase = (SELECT oid FROM pg_database WHERE datname = current_database()))
 ORDER BY 1, 2, 3
