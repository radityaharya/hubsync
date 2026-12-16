-- Rewind point for one channel on a spoke. target_commit is the earliest
-- retained transaction started at or after the requested timestamp; the
-- cursor moves to target_commit - 1. oldest_commit and oldest_started describe
-- the retained history; target_day_retained says whether the daily hs_txn
-- partition covering the requested timestamp is still attached.
SELECT min(commit_no) FILTER (WHERE started_at >= $2) AS target_commit,
       min(commit_no) AS oldest_commit,
       min(started_at) AS oldest_started,
       EXISTS (
         SELECT 1
           FROM pg_inherits i
           JOIN pg_class c ON c.oid = i.inhrelid
          WHERE i.inhparent = 'hs_txn'::regclass
            AND c.relname = 'hs_txn_' ||
                to_char(($2::timestamptz AT TIME ZONE 'UTC')::date, 'YYYYMMDD')
       ) AS target_day_retained
  FROM hs_txn
 WHERE channel = $1
   AND commit_no IS NOT NULL
