SELECT 'hs_txn_default'::text AS tbl, day, count(*)::bigint AS rows
FROM hs_txn_default
GROUP BY day
UNION ALL
SELECT 'hs_outbox_default'::text AS tbl, day, count(*)::bigint AS rows
FROM hs_outbox_default
GROUP BY day
ORDER BY 2, 1
