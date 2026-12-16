SELECT channel, max(commit_no)::bigint
  FROM hs_txn
 WHERE commit_no IS NOT NULL
 GROUP BY channel
 ORDER BY channel
