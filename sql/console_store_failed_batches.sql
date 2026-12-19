SELECT b.batch_id,
       b.peer,
       b.channel,
       b.from_no,
       b.to_no,
       b.row_count,
       b.attempts,
       COALESCE(b.last_error, ''),
       b.created_at,
       b.acked_at,
       COALESCE(ft.table_name, '')
FROM hs_batch b
JOIN hs_node n ON n.node_id = b.peer AND n.node_group = 'store'
LEFT JOIN LATERAL (
  SELECT o.table_name
  FROM hs_txn t
  JOIN hs_outbox o ON o.day = t.day AND o.txid = t.txid AND o.channel = t.channel
  WHERE t.channel = b.channel
    AND t.commit_no > b.from_no
    AND t.commit_no <= b.to_no
  ORDER BY t.commit_no, o.seq
  LIMIT 1
) ft ON true
WHERE b.status = 'failed'
ORDER BY b.created_at DESC, b.batch_id DESC
LIMIT $1
