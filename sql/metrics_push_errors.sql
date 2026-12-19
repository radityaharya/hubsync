-- Store nodes whose last push was rejected (hs_meta key push_error:<node_id>).
SELECT substr(key, length('push_error:') + 1) AS node_id
FROM hs_meta
WHERE key LIKE 'push_error:%'
ORDER BY key
LIMIT 2001
