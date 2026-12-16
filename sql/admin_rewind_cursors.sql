SELECT channel, acked_no
  FROM hs_cursor
 WHERE peer = $1
 ORDER BY channel
