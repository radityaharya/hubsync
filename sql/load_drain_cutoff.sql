-- Fixed drain target for one channel during a snapshot load: the highest
-- local commit number committed at the moment the read runs.
SELECT COALESCE(max(commit_no), 0)::bigint
  FROM hs_txn
 WHERE channel = $1
   AND commit_no IS NOT NULL
