-- Batch cut in one round trip: the peer's acked cursor, the channel's
-- max_rows and max_bytes (NULL when the channel has no hs_channel row), the
-- gap-check inputs (oldest retained commit_no and purge watermark), and the
-- candidate transactions after the cursor with their running row and byte
-- totals. Bytes are the text length of the jsonb (what goes on the wire; the
-- stored size is TOAST-compressed and can be 70x smaller) plus 96 bytes of line
-- framing per row; only transactions that can still fit under max_rows are measured, so
-- the extra outbox read is bounded by one batch.
-- $1 peer, $2 channel, $3 candidate window: the cut asks for a small one first
-- and a larger one only when the small one ended before max_rows or max_bytes
-- did, so a backlog of wide rows is not measured past the one batch it yields.
-- Every output row repeats the cursor, max_rows and gap inputs; when there is
-- no candidate a single row with NULL commit_no is returned so the caller still
-- learns them.
-- The cursor row is read FOR SHARE and so held until the cut commits: a rewind
-- (which updates it) waits for the batch to be inserted and then deletes it,
-- instead of committing between this read and the insert and leaving a batch
-- that starts after the rewound cursor.
WITH cur AS (
  SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = $2 FOR SHARE), 0) AS acked_no,
         EXISTS (SELECT 1 FROM hs_cursor WHERE peer = $1 AND channel = $2) AS has_cursor
),
ch AS (
  SELECT (SELECT max_rows FROM hs_channel WHERE channel = $2)::bigint AS max_rows,
         (SELECT max_bytes FROM hs_channel WHERE channel = $2)::bigint AS max_bytes
),
ret AS (
  SELECT min(m.commit_no)::bigint AS oldest_commit_no  -- over all channels: numbers are global
    FROM (
      -- one index probe per distinct channel on (channel, commit_no), not a scan of every retained partition
      WITH RECURSIVE ch(channel) AS (
        (SELECT channel FROM hs_txn ORDER BY channel LIMIT 1)
        UNION ALL
        SELECT (SELECT t.channel FROM hs_txn t WHERE t.channel > ch.channel ORDER BY t.channel LIMIT 1)
          FROM ch WHERE ch.channel IS NOT NULL
      )
      SELECT (SELECT min(t.commit_no) FROM hs_txn t
               WHERE t.channel = ch.channel AND t.commit_no IS NOT NULL) AS commit_no
        FROM ch WHERE ch.channel IS NOT NULL
    ) m
),
meta AS (
  SELECT EXISTS (SELECT 1 FROM hs_meta WHERE key = 'purge_watermark') AS purge_seen,
         COALESCE(
           (SELECT value::bigint FROM hs_meta
             WHERE key = 'purge_watermark:' || $2
               AND value ~ '^[0-9]+$'),
           0
         )::bigint AS purged_through
),
cand AS (
  SELECT t.commit_no, t.day, t.txid, t.row_count,
         sum(t.row_count) OVER (ORDER BY t.commit_no) AS rows_so_far
  FROM hs_txn t, cur
  WHERE t.channel = $2 AND t.commit_no > cur.acked_no AND t.commit_no IS NOT NULL
  ORDER BY t.commit_no
  LIMIT $3
),
sized AS (
  SELECT c.commit_no, c.rows_so_far,
         sum(b.bytes) OVER (ORDER BY c.commit_no) AS bytes_so_far
  FROM cand c CROSS JOIN ch
  LEFT JOIN LATERAL (
    SELECT sum(octet_length(o.row_data::text) + octet_length(o.pk::text) + 96)::bigint AS bytes
      FROM hs_outbox o
     WHERE o.day = c.day AND o.txid = c.txid AND o.channel = $2
       AND c.rows_so_far - c.row_count < coalesce(ch.max_rows, 20000)
  ) b ON true
)
SELECT cur.acked_no, ch.max_rows, ch.max_bytes,
       ret.oldest_commit_no, cur.has_cursor, meta.purge_seen, meta.purged_through,
       sized.commit_no, sized.rows_so_far, sized.bytes_so_far
FROM cur CROSS JOIN ch CROSS JOIN ret CROSS JOIN meta LEFT JOIN sized ON true
ORDER BY sized.commit_no
