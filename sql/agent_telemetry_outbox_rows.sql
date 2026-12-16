-- Estimated rows across attached hs_outbox partitions from pg_class.reltuples.
SELECT coalesce(sum(GREATEST(c.reltuples, 0)), 0)::bigint
FROM pg_inherits i
JOIN pg_class c ON c.oid = i.inhrelid
WHERE i.inhparent = 'hs_outbox'::regclass
