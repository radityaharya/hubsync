SELECT channel,
       bool_or(commit_no IS NULL) AS uncommitted,
       max(commit_no)
FROM hs_txn
WHERE day = $1::date
GROUP BY channel
ORDER BY channel
