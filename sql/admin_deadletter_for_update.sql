SELECT status
  FROM hs_dead_letter
 WHERE id = $1
   FOR UPDATE
