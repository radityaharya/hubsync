-- Clear a node's skip-outbox-drain override: consumed when a load finishes,
-- by an active-status hello to drop a stale pre-fix override, and by a normal
-- admin reload or node re-registration.
DELETE FROM hs_meta
 WHERE key = 'reload_skip_outbox_drain:' || $1
