DELETE FROM hs_applied_batch
WHERE ctid IN (
  SELECT ctid FROM hs_applied_batch
  WHERE applied_at < $1
  ORDER BY applied_at
  LIMIT 10000
)
