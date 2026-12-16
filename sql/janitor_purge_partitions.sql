SELECT c.relname
FROM pg_inherits i
JOIN pg_class c ON c.oid = i.inhrelid
WHERE i.inhparent IN ('hs_txn'::regclass, 'hs_outbox'::regclass)
  AND c.relname ~ '^hs_(txn|outbox)_[0-9]{8}$'
ORDER BY c.relname
