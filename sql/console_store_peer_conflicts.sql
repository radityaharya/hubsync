SELECT at, table_name, decision
FROM hs_conflict_log
WHERE origin = $1
ORDER BY at DESC, id DESC
LIMIT 100
