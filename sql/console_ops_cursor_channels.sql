SELECT channel
FROM hs_cursor
WHERE peer = $1
ORDER BY channel
