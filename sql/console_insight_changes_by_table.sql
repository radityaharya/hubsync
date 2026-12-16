-- Row counts per synced table in hs_outbox for the day range.
SELECT table_name, count(*)::bigint AS rows
FROM hs_outbox
WHERE day >= ($1::timestamptz AT TIME ZONE 'UTC')::date
  AND day <= ($2::timestamptz AT TIME ZONE 'UTC')::date
GROUP BY table_name
ORDER BY rows DESC, table_name ASC
