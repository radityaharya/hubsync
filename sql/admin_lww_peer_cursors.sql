-- Peers whose cursor must have passed a deletion before its tombstone may be
-- hard-deleted. Active store nodes always hold the floor. Disabled (paused)
-- and blocked nodes hold it while they are within max_outbox_age of last_seen
-- (or created_at); once stale they still hold it unless their cursor is
-- already below purge_watermark:<channel>, in which case the delivery-gap
-- check forces a needs_load snapshot before incremental rows are consumed.
-- A missing or non-numeric channel watermark counts as 0, so a stale peer with
-- no cursor/watermark still holds the floor. needs_load and loading nodes take
-- a fresh snapshot instead.
WITH watermark AS (
  SELECT COALESCE(
           (SELECT value::bigint
              FROM hs_meta
             WHERE key = 'purge_watermark:' || $1
               AND value ~ '^[0-9]+$'),
           0
         )::bigint AS purge_watermark
)
SELECT n.node_id, COALESCE(c.acked_no, 0)::bigint AS acked_no
  FROM hs_node n
 CROSS JOIN watermark w
  LEFT JOIN hs_cursor c ON c.peer = n.node_id AND c.channel = $1
 WHERE n.node_group = 'store'
   AND (
     n.status = 'active'
     OR (
       n.status IN ('disabled', 'blocked')
       AND (
         COALESCE(n.last_seen, n.created_at) >= $3::timestamptz
         OR COALESCE(c.acked_no, 0)::bigint >= w.purge_watermark
       )
     )
   )
   AND n.node_id <> $2
 ORDER BY n.node_id
