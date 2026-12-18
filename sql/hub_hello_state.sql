-- Read after hub_hello.sql in the same transaction. The node UPDATE already
-- waited for any concurrent reload to commit, so this fresh statement snapshot
-- sees the same committed status and skip-drain override state.
SELECT COALESCE((SELECT value FROM hs_meta WHERE key = 'config_version'), '0'),
       EXISTS (
         SELECT 1 FROM hs_meta
          WHERE key = 'reload_skip_outbox_drain:' || $1
       )
