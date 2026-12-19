-- Undelivered backlog on the hub's sending side for one channel: any open
-- batch (ready/sent/failed), or any committed hub hs_txn not yet acked by a
-- store peer that still holds the purge floor. Mirrors
-- admin_lww_peer_cursors.sql: active store nodes always hold the floor.
-- Disabled (paused) and blocked nodes hold it while they are within
-- max_outbox_age of last_seen (or created_at); once stale they still hold it
-- unless their cursor is already below purge_watermark:<channel>, in which
-- case the delivery-gap check forces a needs_load snapshot before incremental
-- rows are consumed. A missing or non-numeric channel watermark counts as 0,
-- so a stale peer with no cursor/watermark still holds the floor. needs_load
-- and loading nodes take a fresh snapshot instead. A cursor row without a
-- matching node still counts as a conservative delivery target.
WITH watermark AS (
  SELECT COALESCE(
           (SELECT value::bigint
              FROM hs_meta
             WHERE key = 'purge_watermark:' || $1
               AND value ~ '^[0-9]+$'),
           0
         )::bigint AS purge_watermark
),
peers AS (
  SELECT n.node_id,
         COALESCE(c.acked_no, 0)::bigint AS acked_no
    FROM hs_node n
   CROSS JOIN watermark w
    LEFT JOIN hs_cursor c
      ON c.peer = n.node_id
     AND c.channel = $1
   WHERE n.node_group = 'store'
     AND (
       n.status = 'active'
       OR (
         n.status IN ('disabled', 'blocked')
         AND (
           COALESCE(n.last_seen, n.created_at) >= $2::timestamptz
           OR COALESCE(c.acked_no, 0)::bigint >= w.purge_watermark
         )
       )
     )
  UNION ALL
  SELECT c.peer, c.acked_no
    FROM hs_cursor c
   WHERE c.channel = $1
     AND NOT EXISTS (SELECT 1 FROM hs_node n WHERE n.node_id = c.peer)
)
SELECT
  (SELECT count(*)
     FROM hs_batch
    WHERE channel = $1
      AND status <> 'acked')::bigint AS open_batches,
  (SELECT count(*)
     FROM hs_txn t
    WHERE t.channel = $1
      AND t.commit_no IS NOT NULL
      AND EXISTS (
        SELECT 1
          FROM peers p
         WHERE t.commit_no > p.acked_no
      ))::bigint AS unacked_txns
