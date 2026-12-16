SELECT t.commit_no, o.seq, o.origin, o.table_name, o.op, o.pk, o.row_data
FROM hs_txn t
JOIN hs_outbox o ON o.day = t.day AND o.txid = t.txid AND o.channel = t.channel
LEFT JOIN hs_node og ON og.node_id = o.origin
WHERE t.channel = $1 AND t.commit_no > $2 AND t.commit_no <= $3
/* routing_predicate */
ORDER BY t.commit_no, o.seq
