-- +goose Up
-- Capture hardening:
-- 1. Capture, touch, TRUNCATE-guard and commit-ticket triggers fire even when
--    session_replication_role is replica or local (pg_restore, ETL tools). The
--    trigger functions still skip capture for the applier through
--    hubsync.applying, which is honoured only for the role recorded in
--    hs_meta.applying_role (written by admin init).
-- 2. hs_applying() checks hubsync.applying = 'on' and, when applying_role is
--    present, that current_user is that role. A missing key (an old install
--    before admin init is re-run) keeps the previous behaviour; doctor warns.

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION hs_applying() RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE
  apply_role text;
BEGIN
  IF coalesce(current_setting('hubsync.applying', true), '') <> 'on' THEN
    RETURN false;
  END IF;
  SELECT value INTO apply_role FROM hs_meta WHERE key = 'applying_role';
  IF apply_role IS NULL OR apply_role = '' THEN
    RETURN true;
  END IF;
  RETURN current_user = apply_role;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION hs_capture_row() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  ch  text := TG_ARGV[0];
  org text := current_setting('hubsync.node_id');
  tbl text := TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME;
  jn jsonb; jo jsonb; new_pk jsonb := '{}'; old_pk jsonb := '{}'; i int;
BEGIN
  IF hs_applying() THEN RETURN NULL; END IF;
  IF TG_OP <> 'DELETE' THEN jn := to_jsonb(NEW); END IF;
  IF TG_OP <> 'INSERT' THEN jo := to_jsonb(OLD); END IF;
  IF TG_OP = 'UPDATE' AND jo = jn
     AND hs_fx_marker(OLD, jo) IS NOT DISTINCT FROM hs_fx_marker(NEW, jn) THEN RETURN NULL; END IF;  -- no-op update
  IF pg_column_size(coalesce(jn, jo)) > 1048576 THEN
    RAISE EXCEPTION 'hubsync: row in % exceeds 1 MiB', tbl;
  END IF;
  FOR i IN 1 .. TG_NARGS - 1 LOOP
    IF jn IS NOT NULL THEN new_pk := new_pk || jsonb_build_object(TG_ARGV[i], jn -> TG_ARGV[i]); END IF;
    IF jo IS NOT NULL THEN old_pk := old_pk || jsonb_build_object(TG_ARGV[i], jo -> TG_ARGV[i]); END IF;
  END LOOP;
  IF TG_OP <> 'DELETE' THEN jn := hs_fx_merge(NEW, jn); END IF;
  IF TG_OP = 'UPDATE' AND old_pk <> new_pk THEN                       -- key change
    INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
    VALUES (ch, org, tbl, 'D', old_pk, jo), (ch, org, tbl, 'I', new_pk, jn);
    PERFORM hs_register(ch, 2);
  ELSE
    INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
    VALUES (ch, org, tbl, left(TG_OP, 1),
            CASE WHEN TG_OP = 'DELETE' THEN old_pk ELSE new_pk END, coalesce(jn, jo));
    PERFORM hs_register(ch, 1);
  END IF;
  RETURN NULL;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION hs_block_truncate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NOT hs_applying() THEN
    RAISE EXCEPTION 'hubsync: TRUNCATE is not allowed on synced table %', TG_TABLE_NAME;
  END IF;
  RETURN NULL;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION hs_touch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF hs_applying() THEN
    RETURN NEW;
  END IF;
  NEW.updated_at := clock_timestamp();
  NEW.updated_by := current_setting('hubsync.node_id');
  RETURN NEW;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION hs_block_lww_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF hs_applying() THEN
    RETURN OLD;
  END IF;
  RAISE EXCEPTION 'hubsync: hard DELETE on last-write-wins table %; use soft delete (deleted_at)', TG_TABLE_NAME
    USING ERRCODE = 'P0001';
END $$;
-- +goose StatementEnd

-- Existing statement-mode generated functions keep their inline applying
-- guard; rewrite that guard in place so an old
-- install gains the role check as soon as admin init records applying_role.
-- +goose StatementBegin
DO $$
DECLARE
  r record;
BEGIN
  FOR r IN
    SELECT p.oid::regprocedure::text AS sig, pg_get_functiondef(p.oid) AS def
      FROM pg_proc p
      JOIN pg_namespace n ON n.oid = p.pronamespace
     WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
       AND p.proname LIKE 'hs_cap_%'
       AND p.pronargs = 0
  LOOP
    IF position('coalesce(current_setting(''hubsync.applying'', true), '''') = ''on''' in r.def) > 0 THEN
      EXECUTE replace(r.def,
        'coalesce(current_setting(''hubsync.applying'', true), '''') = ''on''',
        'hs_applying()');
    END IF;
  END LOOP;
END $$;
-- +goose StatementEnd

-- Fresh installs record the migration role; admin init overwrites it with the
-- role running init. Existing installs keep the backward-compatible fallback
-- until admin init is re-run (doctor warns).
INSERT INTO hs_meta (key, value)
SELECT 'applying_role', current_user
 WHERE NOT EXISTS (SELECT 1 FROM hs_meta WHERE key = 'node_id')
   AND NOT EXISTS (SELECT 1 FROM hs_meta WHERE key = 'applying_role')
ON CONFLICT (key) DO NOTHING;

-- ALTER TABLE ... ENABLE TRIGGER takes SHARE ROW EXCLUSIVE. Capturing writers
-- lock their table and then hs_txn (hs_register), so hs_txn and its partitions
-- go last to take the locks in the writers' order; otherwise a live write
-- deadlocks the upgrade (seen in TestUPG1 with traffic running).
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
     ORDER BY (c.relname = 'hs_txn' OR c.relname LIKE 'hs\_txn\_%'), n.nspname, c.relname, t.tgname
  LOOP
    EXECUTE format('ALTER TABLE %I.%I ENABLE ALWAYS TRIGGER %I',
                   r.nspname, r.relname, r.tgname);
  END LOOP;
END $$;
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION hs_capture_row() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  ch  text := TG_ARGV[0];
  org text := current_setting('hubsync.node_id');
  tbl text := TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME;
  jn jsonb; jo jsonb; new_pk jsonb := '{}'; old_pk jsonb := '{}'; i int;
BEGIN
  IF coalesce(current_setting('hubsync.applying', true), '') = 'on' THEN RETURN NULL; END IF;
  IF TG_OP <> 'DELETE' THEN jn := to_jsonb(NEW); END IF;
  IF TG_OP <> 'INSERT' THEN jo := to_jsonb(OLD); END IF;
  IF TG_OP = 'UPDATE' AND jo = jn
     AND hs_fx_marker(OLD, jo) IS NOT DISTINCT FROM hs_fx_marker(NEW, jn) THEN RETURN NULL; END IF;  -- no-op update
  IF pg_column_size(coalesce(jn, jo)) > 1048576 THEN
    RAISE EXCEPTION 'hubsync: row in % exceeds 1 MiB', tbl;
  END IF;
  FOR i IN 1 .. TG_NARGS - 1 LOOP
    IF jn IS NOT NULL THEN new_pk := new_pk || jsonb_build_object(TG_ARGV[i], jn -> TG_ARGV[i]); END IF;
    IF jo IS NOT NULL THEN old_pk := old_pk || jsonb_build_object(TG_ARGV[i], jo -> TG_ARGV[i]); END IF;
  END LOOP;
  IF TG_OP <> 'DELETE' THEN jn := hs_fx_merge(NEW, jn); END IF;
  IF TG_OP = 'UPDATE' AND old_pk <> new_pk THEN                       -- key change
    INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
    VALUES (ch, org, tbl, 'D', old_pk, jo), (ch, org, tbl, 'I', new_pk, jn);
    PERFORM hs_register(ch, 2);
  ELSE
    INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
    VALUES (ch, org, tbl, left(TG_OP, 1),
            CASE WHEN TG_OP = 'DELETE' THEN old_pk ELSE new_pk END, coalesce(jn, jo));
    PERFORM hs_register(ch, 1);
  END IF;
  RETURN NULL;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION hs_block_truncate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF coalesce(current_setting('hubsync.applying', true), '') <> 'on' THEN
    RAISE EXCEPTION 'hubsync: TRUNCATE is not allowed on synced table %', TG_TABLE_NAME;
  END IF;
  RETURN NULL;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION hs_touch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF coalesce(current_setting('hubsync.applying', true), '') = 'on' THEN
    RETURN NEW;
  END IF;
  NEW.updated_at := clock_timestamp();
  NEW.updated_by := current_setting('hubsync.node_id');
  RETURN NEW;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION hs_block_lww_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF coalesce(current_setting('hubsync.applying', true), '') = 'on' THEN
    RETURN OLD;
  END IF;
  RAISE EXCEPTION 'hubsync: hard DELETE on last-write-wins table %; use soft delete (deleted_at)', TG_TABLE_NAME
    USING ERRCODE = 'P0001';
END $$;
-- +goose StatementEnd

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
     ORDER BY (c.relname = 'hs_txn' OR c.relname LIKE 'hs\_txn\_%'), n.nspname, c.relname, t.tgname
  LOOP
    EXECUTE format('ALTER TABLE %I.%I ENABLE TRIGGER %I',
                   r.nspname, r.relname, r.tgname);
  END LOOP;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
DO $$
DECLARE
  r record;
BEGIN
  FOR r IN
    SELECT p.oid::regprocedure::text AS sig, pg_get_functiondef(p.oid) AS def
      FROM pg_proc p
      JOIN pg_namespace n ON n.oid = p.pronamespace
     WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
       AND p.proname LIKE 'hs_cap_%'
       AND p.pronargs = 0
  LOOP
    IF position('hs_applying()' in r.def) > 0 THEN
      EXECUTE replace(
        replace(r.def, 'public.hs_applying()',
          'coalesce(current_setting(''hubsync.applying'', true), '''') = ''on'''),
        'hs_applying()',
        'coalesce(current_setting(''hubsync.applying'', true), '''') = ''on''');
    END IF;
  END LOOP;
END $$;
-- +goose StatementEnd

DELETE FROM hs_meta WHERE key = 'applying_role';
DROP FUNCTION IF EXISTS hs_applying();
