-- Failed batches shown under "failing now"; grouped by channel and error by
-- the caller. Content is never returned, only the sanitized error text.
SELECT peer,
       batch_id::text AS batch_id,
       channel,
       coalesce(last_error, '') AS last_error,
       created_at
FROM hs_batch
WHERE status = 'failed'
ORDER BY created_at ASC, batch_id ASC
