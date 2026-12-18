-- Fixed drain target for one channel during a snapshot load: the highest
-- commit number above the local hub cursor among transactions that have an
-- outbox row for a table the load will replace. A channel shared with a busy
-- store->hub-only table keeps those commits above the cutoff, so that table's
-- backlog does not inflate the locked drain.
SELECT COALESCE(max(t.commit_no), 0)::bigint
  FROM hs_txn t
  JOIN hs_outbox o
    ON o.day = t.day
   AND o.txid = t.txid
   AND o.channel = t.channel
 WHERE t.channel = $1
   AND t.commit_no IS NOT NULL
   AND o.table_name = ANY($2::text[])
   AND t.commit_no > COALESCE(
         (SELECT cur.acked_no
            FROM hs_cursor cur
           WHERE cur.peer = $3 AND cur.channel = $1), 0)
