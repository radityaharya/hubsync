SELECT c.channel, COALESCE(cur.acked_no, 0)::bigint AS acked_no
FROM (SELECT DISTINCT channel FROM hs_txn WHERE day = $1::date) c
LEFT JOIN hs_cursor cur ON cur.peer = 'hub' AND cur.channel = c.channel
ORDER BY c.channel
