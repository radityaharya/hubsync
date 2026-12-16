UPDATE hs_cursor
   SET acked_no = $2,
       updated_at = $3
 WHERE peer = 'hub'
   AND channel = $1
