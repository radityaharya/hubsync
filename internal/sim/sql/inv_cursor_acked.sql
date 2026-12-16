SELECT acked_no
  FROM hs_cursor
 WHERE peer = $1
   AND channel = $2
