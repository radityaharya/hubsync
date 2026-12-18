-- +goose Up
-- hs_applying() without a per-row table lookup.
--
-- Migration 00009's hs_applying() is PL/pgSQL and reads hs_meta.applying_role
-- on every call; capture and hs_touch call it once per applied row, so the hub
-- apply path paid about 23 us per row for it. The recorded role now lives in
-- the function body instead: hs_applying_refresh() regenerates hs_applying()
-- as a one-line SQL function the planner inlines into the trigger
-- expressions. A trigger on hs_meta runs it whenever applying_role is
-- inserted, changed or deleted, so admin init and manual edits take effect
-- immediately. Semantics are unchanged: hubsync.applying = 'on' is honoured
-- only for the recorded role, and for every role when the key is absent (old
-- installs; doctor warns).
--
-- The role is not cached in a session setting: any client can set those, so
-- a cached "applier" flag would let any role skip capture.

-- +goose StatementBegin
CREATE FUNCTION hs_applying_refresh() RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
DECLARE
  apply_role text;
  body text;
BEGIN
  SELECT value INTO apply_role FROM hs_meta WHERE key = 'applying_role';
  IF apply_role IS NULL OR apply_role = '' THEN
    body := $b$SELECT coalesce(current_setting('hubsync.applying', true), '') = 'on'$b$;
  ELSE
    body := format(
      $b$SELECT coalesce(current_setting('hubsync.applying', true), '') = 'on' AND current_user = %L::name$b$,
      apply_role);
  END IF;
  EXECUTE format(
    'CREATE OR REPLACE FUNCTION hs_applying() RETURNS boolean LANGUAGE sql STABLE AS %L',
    body);
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE FUNCTION hs_meta_applying_role_changed() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  PERFORM hs_applying_refresh();
  RETURN NULL;
END $$;
-- +goose StatementEnd

CREATE TRIGGER hs_meta_applying_role_ins AFTER INSERT ON hs_meta
  FOR EACH ROW WHEN (NEW.key = 'applying_role')
  EXECUTE FUNCTION hs_meta_applying_role_changed();
CREATE TRIGGER hs_meta_applying_role_upd AFTER UPDATE ON hs_meta
  FOR EACH ROW WHEN (NEW.key = 'applying_role' OR OLD.key = 'applying_role')
  EXECUTE FUNCTION hs_meta_applying_role_changed();
CREATE TRIGGER hs_meta_applying_role_del AFTER DELETE ON hs_meta
  FOR EACH ROW WHEN (OLD.key = 'applying_role')
  EXECUTE FUNCTION hs_meta_applying_role_changed();

SELECT hs_applying_refresh();

-- +goose Down
DROP TRIGGER IF EXISTS hs_meta_applying_role_ins ON hs_meta;
DROP TRIGGER IF EXISTS hs_meta_applying_role_upd ON hs_meta;
DROP TRIGGER IF EXISTS hs_meta_applying_role_del ON hs_meta;
DROP FUNCTION IF EXISTS hs_meta_applying_role_changed();
DROP FUNCTION IF EXISTS hs_applying_refresh();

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
