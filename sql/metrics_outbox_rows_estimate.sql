-- Estimated rows per channel in the attached daily hs_outbox partitions:
-- pg_class.reltuples per partition multiplied by the channel frequencies from
-- pg_stats. Used only when the estimated total is at least 5,000,000 rows so a
-- scrape never scans the whole outbox.
WITH parts AS (
  SELECT c.relname, GREATEST(c.reltuples, 0)::double precision AS est
  FROM pg_inherits i
  JOIN pg_class c ON c.oid = i.inhrelid
  WHERE i.inhparent = 'hs_outbox'::regclass
    AND i.inhrelid <> 'hs_outbox_default'::regclass
),
freq AS (
  SELECT s.tablename,
         u.channel,
         u.freq
  FROM pg_stats s
  CROSS JOIN LATERAL unnest(s.most_common_vals::text::text[], s.most_common_freqs) AS u(channel, freq)
  WHERE s.schemaname = 'public'
    AND s.attname = 'channel'
    AND s.tablename IN (SELECT relname FROM parts)
)
SELECT f.channel,
       round(sum(p.est * f.freq))::bigint AS rows
FROM parts p
JOIN freq f ON f.tablename = p.relname
GROUP BY f.channel
ORDER BY f.channel
