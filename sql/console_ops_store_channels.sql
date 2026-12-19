SELECT DISTINCT t.channel
FROM hs_table t
JOIN hs_route r ON r.table_name = t.table_name
WHERE r.enabled AND r.to_group = 'store'
ORDER BY t.channel
