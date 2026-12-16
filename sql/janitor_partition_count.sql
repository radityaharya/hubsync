SELECT count(*)::int
FROM pg_inherits
WHERE inhparent = 'hs_outbox'::regclass
  AND inhrelid <> 'hs_outbox_default'::regclass
