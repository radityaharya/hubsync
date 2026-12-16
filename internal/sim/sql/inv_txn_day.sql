SELECT channel,
       count(*) FILTER (WHERE commit_no IS NULL)::bigint,
       coalesce(max(commit_no), 0)::bigint
  FROM public.hs_txn
 WHERE day = $1
 GROUP BY channel
 ORDER BY channel
