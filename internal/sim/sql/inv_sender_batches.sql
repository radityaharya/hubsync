SELECT batch_id::text, from_no, to_no, status
  FROM hs_batch
 WHERE peer = $1
   AND channel = $2
 ORDER BY from_no, to_no, batch_id
