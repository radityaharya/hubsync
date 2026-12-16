DELETE FROM hs_batch
 WHERE peer = $1
   AND created_at >= $2
 RETURNING channel, from_no
