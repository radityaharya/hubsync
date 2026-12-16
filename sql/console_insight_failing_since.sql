-- Oldest failed batch creation time: the "failing since" tile.
SELECT min(created_at) AS since
FROM hs_batch
WHERE status = 'failed'
