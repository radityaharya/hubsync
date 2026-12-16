-- Per-channel pending transaction count and oldest unacked transaction age
-- from the local hs_txn and hs_cursor rows for the peer (hub).
WITH channels AS (
  SELECT channel FROM hs_channel
  UNION
  SELECT channel FROM hs_cursor WHERE peer = $2
),
acked AS (
  SELECT channel, acked_no
  FROM hs_cursor
  WHERE peer = $2
)
SELECT ch.channel,
       COUNT(t.commit_no)::bigint AS pending_txns,
       coalesce(GREATEST(EXTRACT(EPOCH FROM ($1::timestamptz - min(t.started_at))), 0), 0)::bigint AS oldest_age_s
FROM channels ch
LEFT JOIN acked a ON a.channel = ch.channel
LEFT JOIN hs_txn t
  ON t.channel = ch.channel
 AND t.commit_no IS NOT NULL
 AND t.commit_no > coalesce(a.acked_no, 0)
GROUP BY ch.channel
ORDER BY ch.channel
