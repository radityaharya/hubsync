-- Local hub-push cursor for one channel; a missing cursor row means 0.
SELECT COALESCE(
         (SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = $2),
         0
       )::bigint
