SELECT commit_no, sum(row_count) OVER (ORDER BY commit_no) AS rows_so_far
FROM hs_txn
WHERE channel = $1 AND commit_no > $2 AND commit_no IS NOT NULL
ORDER BY commit_no
LIMIT 10000
