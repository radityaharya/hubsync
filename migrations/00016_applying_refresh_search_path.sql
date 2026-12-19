-- +goose Up
-- Harden the hs_applying() refresh path. hs_applying_refresh() is SECURITY
-- DEFINER because the hs_meta trigger can run for a role that does not own
-- hs_applying(), and it executes DDL; its previous definition was created in
-- migration 00011 with SET search_path FROM CURRENT and unqualified hs_meta /
-- hs_applying names. On a database migrated with a hostile or non-default
-- search_path that captured an unsafe path and could read a shadow hs_meta or
-- replace/create hs_applying in another schema. Pin a safe search_path and
-- schema-qualify both objects. The trigger wrapper also gets a fixed
-- search_path and qualifies its call. Ownership, grants and behaviour are
-- unchanged.
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_applying_refresh() RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  apply_role text;
  body text;
BEGIN
  SELECT value INTO apply_role FROM public.hs_meta WHERE key = 'applying_role';
  IF apply_role IS NULL OR apply_role = '' THEN
    body := $b$SELECT coalesce(current_setting('hubsync.applying', true), '') = 'on'$b$;
  ELSE
    body := format(
      $b$SELECT coalesce(current_setting('hubsync.applying', true), '') = 'on' AND current_user = %L::name$b$,
      apply_role);
  END IF;
  EXECUTE format(
    'CREATE OR REPLACE FUNCTION public.hs_applying() RETURNS boolean LANGUAGE sql STABLE AS %L',
    body);
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_meta_applying_role_changed() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  PERFORM public.hs_applying_refresh();
  RETURN NULL;
END $$;
-- +goose StatementEnd

SELECT public.hs_applying_refresh();

-- +goose Down
-- Restore the migration 00011 definitions (unqualified names, search_path
-- captured at creation time) so a schema rollback to 15 matches a fresh 15.
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION public.hs_applying_refresh() RETURNS void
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
CREATE OR REPLACE FUNCTION public.hs_meta_applying_role_changed() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  PERFORM hs_applying_refresh();
  RETURN NULL;
END $$;
-- +goose StatementEnd
