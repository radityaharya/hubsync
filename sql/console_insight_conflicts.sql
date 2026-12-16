-- Conflicts per table and origin in a time window.
SELECT table_name, origin, count(*)::bigint AS conflicts
FROM hs_conflict_log
WHERE at >= $1
  AND at <= $2
GROUP BY table_name, origin
ORDER BY table_name, origin
