SELECT id,
       at,
       table_name,
       pk,
       origin,
       decision,
       local_row,
       incoming
FROM hs_conflict_log
WHERE ($1 = '' OR table_name = $1)
  AND ($2 = '' OR origin = $2)
  AND ($3::timestamptz IS NULL OR at >= $3)
  AND ($4 = 0 OR id < $4)
ORDER BY id DESC
LIMIT $5
