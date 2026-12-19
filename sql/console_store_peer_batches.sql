SELECT b.batch_id,
       b.peer,
       b.channel,
       b.from_no,
       b.to_no,
       b.txn_count,
       b.row_count,
       b.status,
       b.attempts,
       b.last_error,
       b.created_at,
       b.acked_at,
       COALESCE(ft.table_name, '')
FROM hs_batch b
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
WHERE b.peer = $1
  AND (b.status = 'failed' OR (b.status = 'acked' AND b.attempts > 0))
ORDER BY CASE WHEN b.status = 'acked' THEN COALESCE(b.acked_at, b.created_at) ELSE b.created_at END DESC,
         b.batch_id DESC
LIMIT $2
