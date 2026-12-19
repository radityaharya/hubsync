UPDATE hs_cursor
   SET epoch = hs_next_epoch(epoch)
 WHERE peer = $1
