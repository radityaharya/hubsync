SELECT t.name,
       EXISTS (
         SELECT 1
         FROM pg_class c
         JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = 'public' AND c.relname = t.name
       ) AS present
FROM (VALUES
  ('hs_meta'),
  ('hs_node'),
  ('hs_channel'),
  ('hs_table'),
  ('hs_route'),
  ('hs_txn'),
  ('hs_outbox'),
  ('hs_cursor'),
  ('hs_batch'),
  ('hs_applied_batch'),
  ('hs_peer_position'),
  ('hs_conflict_log'),
  ('hs_dead_letter')
) AS t(name)
ORDER BY t.name
