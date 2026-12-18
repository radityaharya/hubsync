-- +goose Up
-- Capture triggers, the touch triggers, the TRUNCATE guard and the commit
-- ticket fire even when session_replication_role is replica or local
-- (pg_restore, ETL tools). The trigger functions still skip capture for the
-- applier through hubsync.applying.
-- +goose StatementBegin
DO $$
DECLARE
  r record;
BEGIN
  FOR r IN
    SELECT n.nspname, c.relname, t.tgname
      FROM pg_trigger t
      JOIN pg_class c ON c.oid = t.tgrelid
      JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE NOT t.tgisinternal
       AND (t.tgname LIKE 'hs_cap_%'
            OR t.tgname IN ('hs_no_truncate', 'hs_touch', 'hs_lww_nodelete', 'hs_commit_ticket'))
     ORDER BY n.nspname, c.relname, t.tgname
  LOOP
    EXECUTE format('ALTER TABLE %I.%I ENABLE ALWAYS TRIGGER %I',
                   r.nspname, r.relname, r.tgname);
  END LOOP;
END $$;
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DO $$
DECLARE
  r record;
BEGIN
  FOR r IN
    SELECT n.nspname, c.relname, t.tgname
      FROM pg_trigger t
      JOIN pg_class c ON c.oid = t.tgrelid
      JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE NOT t.tgisinternal
       AND (t.tgname LIKE 'hs_cap_%'
            OR t.tgname IN ('hs_no_truncate', 'hs_touch', 'hs_lww_nodelete', 'hs_commit_ticket'))
     ORDER BY n.nspname, c.relname, t.tgname
  LOOP
    EXECUTE format('ALTER TABLE %I.%I ENABLE TRIGGER %I',
                   r.nspname, r.relname, r.tgname);
  END LOOP;
END $$;
-- +goose StatementEnd
