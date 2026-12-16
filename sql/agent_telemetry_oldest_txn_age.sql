-- Age in seconds of the oldest retained hs_txn row, 0 when none.
SELECT coalesce(GREATEST(EXTRACT(EPOCH FROM ($1::timestamptz - min(started_at))), 0), 0)::bigint
FROM hs_txn
