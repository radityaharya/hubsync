DELETE FROM hs_meta
 WHERE key = 'reload_skip_outbox_drain:' || $1
