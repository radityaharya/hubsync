-- Earliest commit number per channel whose transaction started at or after the
-- rewind target. Open transactions (commit_no IS NULL) cannot be re-cut yet.
SELECT channel, min(commit_no)::bigint AS commit_no
  FROM hs_txn
 WHERE started_at >= $1
   AND commit_no IS NOT NULL
 GROUP BY channel
 ORDER BY channel
