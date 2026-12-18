UPDATE hs_conflict_log
   SET resolution = 'accepted',
       resolved_at = $2,
       resolved_by = $3
 WHERE id = $1
   AND resolution IS NULL
RETURNING 1
