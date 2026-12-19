-- Current WAL timeline (the first 8 hex digits of the current WAL file name)
-- and the one recorded in hs_meta. Run after the fence's advisory lock, in the
-- same transaction. $1 hs_meta key.
SELECT substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8),
       coalesce(m.value, ''),
       m.value IS NOT NULL
  FROM (SELECT 1) one
  LEFT JOIN hs_meta m ON m.key = $1
