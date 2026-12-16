-- Attached daily hs_outbox partitions, excluding the DEFAULT partition.
SELECT count(*)::bigint
FROM pg_inherits
WHERE inhparent = 'hs_outbox'::regclass
  AND inhrelid <> 'hs_outbox_default'::regclass
