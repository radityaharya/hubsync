SELECT t.channel,
       bool_or(r.from_group <> 'hub') AS to_hub,
       bool_or(r.to_group <> 'hub') AS from_hub
FROM hs_route r
JOIN hs_table t ON t.table_name = r.table_name
WHERE r.enabled
GROUP BY t.channel
