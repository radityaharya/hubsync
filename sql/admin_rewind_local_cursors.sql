SELECT channel, acked_no
  FROM hs_cursor
 WHERE peer = 'hub'
 ORDER BY channel
