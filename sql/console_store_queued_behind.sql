SELECT COALESCE(SUM(row_count), 0)::bigint
FROM hs_txn
WHERE channel = $1
  AND commit_no IS NOT NULL
  AND commit_no > $2
