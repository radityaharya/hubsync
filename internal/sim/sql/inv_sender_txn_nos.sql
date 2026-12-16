SELECT DISTINCT commit_no
  FROM hs_txn
 WHERE channel = $1
   AND commit_no IS NOT NULL
 ORDER BY commit_no
