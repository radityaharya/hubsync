DELETE FROM hs_batch
 WHERE peer = 'hub'
   AND channel = $1
   AND to_no >= $2
