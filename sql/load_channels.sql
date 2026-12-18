SELECT c.channel,
       GREATEST(
         COALESCE(m.max_no, 0),
         COALESCE(
           (SELECT value::bigint
              FROM hs_meta
             WHERE key = 'purge_watermark:' || c.channel
               AND value ~ '^[0-9]+$'),
           0
         )
       )::bigint
  FROM (
    SELECT DISTINCT t.channel
      FROM hs_route r
      JOIN hs_table t ON t.table_name = r.table_name
     WHERE r.enabled
       AND (
         (r.from_group = 'hub' AND r.to_group = $1)
         OR (r.from_group = 'store' AND r.to_group = 'store' AND $1 = 'store')
       )
  ) c
  LEFT JOIN (
    SELECT channel, max(commit_no) AS max_no
      FROM hs_txn
     WHERE commit_no IS NOT NULL
     GROUP BY channel
  ) m ON m.channel = c.channel
 ORDER BY c.channel
