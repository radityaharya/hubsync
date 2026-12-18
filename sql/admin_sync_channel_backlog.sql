-- Undelivered backlog on the hub's sending side for one channel: any open
-- batch (ready/sent/failed) for a counted peer, or any committed hub hs_txn
-- not yet acked by a store peer that still holds the purge floor. Mirrors
-- admin_lww_peer_cursors.sql and janitor_purge_peer_acked.sql: active stores
-- always count, disabled and blocked stores count only while last_seen (or
-- created_at) is at or after $2 (now minus max_outbox_age), and needs_load /
-- loading stores are covered by a load snapshot. A cursor row without a
-- matching node still counts as a conservative delivery target.
WITH peers AS (
  SELECT n.node_id,
         COALESCE(c.acked_no, 0)::bigint AS acked_no
    FROM hs_node n
    LEFT JOIN hs_cursor c
      ON c.peer = n.node_id
     AND c.channel = $1
   WHERE n.node_group = 'store'
     AND (
       n.status = 'active'
       OR (
         n.status IN ('disabled', 'blocked')
         AND COALESCE(n.last_seen, n.created_at) >= $2::timestamptz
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
     FROM hs_batch b
    WHERE b.channel = $1
      AND b.status <> 'acked'
      AND b.peer IN (SELECT p.node_id FROM peers p))::bigint AS open_batches,
  (SELECT count(*)
     FROM hs_txn t
    WHERE t.channel = $1
      AND t.commit_no IS NOT NULL
      AND t.commit_no > (SELECT min(p.acked_no) FROM peers p))::bigint AS unacked_txns
