DELETE FROM hs_batch
 WHERE peer = $1
   AND channel = $2
   AND to_no >= $3
