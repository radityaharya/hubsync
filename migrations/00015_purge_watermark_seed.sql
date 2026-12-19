-- +goose Up
-- Seed the purge watermark sentinel and per-channel watermarks from existing
-- sender cursors when upgrading a database that has cursors but never
-- recorded a purge watermark (a pre-watermark janitor). Without this, a
-- caught-up cursor on one channel can look behind the channel's oldest
-- retained commit after interleaved commits on another channel and force an
-- unnecessary reload; the no-watermark fallback cannot tell the two apart.
--
-- The seed is a per-channel high-water baseline: the highest existing cursor
-- for the channel, capped at the globally oldest retained commit_no - 1 (so
-- it never exceeds purged history and stays above any rewind clamp or newly
-- loaded cursor), and at zero. Cursors below it are behind purged history,
-- including stale, disabled or abandoned zero cursors; an abandoned low
-- cursor must not lower the baseline for caught-up peers. Fresh databases
-- with no cursors are left unseeded; the first janitor purge records exact
-- watermarks there.
WITH seed AS (
  SELECT NOT EXISTS (SELECT 1 FROM hs_meta WHERE key = 'purge_watermark') AS missing,
         EXISTS (SELECT 1 FROM hs_cursor) AS has_cursor
),
oldest AS (
  SELECT min(commit_no)::bigint AS commit_no
    FROM hs_txn
   WHERE commit_no IS NOT NULL
),
cursors AS (
  SELECT channel, max(acked_no)::bigint AS acked_no
    FROM hs_cursor
   GROUP BY channel
)
INSERT INTO hs_meta (key, value)
SELECT 'purge_watermark', '1'
  FROM seed
 WHERE seed.missing AND seed.has_cursor
UNION ALL
SELECT 'purge_watermark:' || c.channel,
       GREATEST(LEAST(c.acked_no, COALESCE(o.commit_no - 1, c.acked_no)), 0)::text
  FROM cursors c
  CROSS JOIN oldest o
  CROSS JOIN seed
 WHERE seed.missing AND seed.has_cursor
ON CONFLICT (key) DO NOTHING;

-- +goose Down
-- The seeded keys are an idempotent safety baseline and old binaries ignore
-- them; deleting them on rollback could remove later exact purge watermarks.
SELECT 1;
