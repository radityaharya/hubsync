SELECT max(t.commit_no)::bigint
  FROM hs_outbox o
  JOIN hs_txn t ON t.day = o.day AND t.txid = o.txid AND t.channel = o.channel
 WHERE o.table_name = $1
   AND o.pk = $2::jsonb
   AND o.row_data->>'deleted_at' IS NOT NULL
   AND (o.row_data->>'updated_at')::timestamptz = $3::timestamptz
   AND o.row_data->>'updated_by' = $4
   AND t.commit_no IS NOT NULL
