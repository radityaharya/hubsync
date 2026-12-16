SELECT channel, acked_no
  FROM hs_cursor
 WHERE peer = $1
   AND acked_no > 0
 ORDER BY channel
