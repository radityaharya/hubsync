-- Rewind point for each channel on the hub. target_commit is the earliest
-- retained transaction started at or after the requested timestamp; the
-- cursor moves to target_commit - 1. oldest_commit and oldest_started describe
-- the retained history; target_day_retained says whether the daily hs_txn
-- partition covering the requested timestamp is still attached.
--
-- The LEFT JOIN from target_day always returns at least one row even when
-- hs_txn has no committed rows, so Rewind still knows target_day_retained when
-- checking cursors whose channel history was completely purged.
WITH target_day AS (
  SELECT EXISTS (
    SELECT 1
      FROM pg_inherits i
      JOIN pg_class c ON c.oid = i.inhrelid
     WHERE i.inhparent = 'hs_txn'::regclass
       AND c.relname = 'hs_txn_' ||
           to_char(($1::timestamptz AT TIME ZONE 'UTC')::date, 'YYYYMMDD')
  ) AS retained
),
txns AS (
  SELECT channel,
         min(commit_no) FILTER (WHERE started_at >= $1) AS target_commit,
         min(commit_no) AS oldest_commit,
         min(started_at) AS oldest_started
    FROM hs_txn
   WHERE commit_no IS NOT NULL
   GROUP BY channel
)
SELECT t.channel,
       t.target_commit,
       t.oldest_commit,
       t.oldest_started,
       d.retained AS target_day_retained
  FROM target_day d
  LEFT JOIN txns t ON true
 ORDER BY t.channel
