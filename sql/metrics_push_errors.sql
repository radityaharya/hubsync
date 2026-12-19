-- Store nodes whose last push was rejected (hs_meta key push_error:<node_id>).
SELECT n.node_id
FROM hs_meta m
JOIN hs_node n ON n.node_id = substr(m.key, length('push_error:') + 1)
WHERE m.key LIKE 'push_error:%'
ORDER BY m.key
LIMIT 2001
