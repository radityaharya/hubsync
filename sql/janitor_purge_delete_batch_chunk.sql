DELETE FROM hs_batch
WHERE ctid IN (
  SELECT ctid FROM hs_batch
  WHERE status = 'acked' AND acked_at IS NOT NULL AND acked_at < $1
  ORDER BY acked_at
  LIMIT 10000
)
