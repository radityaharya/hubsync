UPDATE hs_dead_letter
   SET status = $2,
       resolved_at = $3,
       resolved_by = $4
 WHERE id = $1
   AND status = 'pending'
RETURNING 1
