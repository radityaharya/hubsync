-- Exact rows per channel in the attached daily hs_outbox partitions.
SELECT channel, count(*)::bigint AS rows
FROM hs_outbox
WHERE tableoid <> 'hs_outbox_default'::regclass
GROUP BY channel
ORDER BY channel
