-- Estimated total rows in the attached daily hs_outbox partitions (excluding
-- the DEFAULT partition), used to choose between an exact count and an
-- estimate.
SELECT coalesce(sum(GREATEST(c.reltuples, 0)), 0)::bigint
FROM pg_inherits i
JOIN pg_class c ON c.oid = i.inhrelid
WHERE i.inhparent = 'hs_outbox'::regclass
  AND i.inhrelid <> 'hs_outbox_default'::regclass
