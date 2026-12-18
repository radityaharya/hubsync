-- Channels whose pending local transactions must reach the hub before an
-- initial load takes its snapshot: every channel of a loaded table (even when
-- the channel is disabled) plus every channel with committed local rows of a
-- loaded table above the hub cursor.
SELECT DISTINCT c.channel
  FROM (
    SELECT t.channel
      FROM hs_table t
     WHERE t.table_name = ANY($1::text[])
    UNION
    SELECT o.channel
      FROM hs_outbox o
      JOIN hs_txn t
        ON t.day = o.day AND t.txid = o.txid AND t.channel = o.channel
     WHERE o.table_name = ANY($1::text[])
       AND t.commit_no IS NOT NULL
       AND t.commit_no > COALESCE(
             (SELECT cur.acked_no FROM hs_cursor cur
               WHERE cur.peer = $2 AND cur.channel = o.channel), 0)
  ) c
 ORDER BY c.channel
