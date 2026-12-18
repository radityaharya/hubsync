-- +goose Up
-- +goose StatementBegin
-- Stable clock wrapper used by hs_touch so tests can simulate a lagging node
-- clock without replacing the trigger function itself.
CREATE FUNCTION hs_touch_clock() RETURNS timestamptz LANGUAGE sql VOLATILE AS $$
  SELECT clock_timestamp()
$$;
-- +goose StatementEnd

-- +goose StatementBegin
-- Called by the hs_touch trigger on every last-write-wins table.
-- Maintains updated_at and updated_by for local writes; leaves incoming
-- values untouched while the applier runs. On UPDATE the stamp is monotonic:
-- a lagging local clock never moves updated_at backwards, so a local edit
-- after applying a newer remote row still wins last-write-wins.
CREATE OR REPLACE FUNCTION hs_touch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF coalesce(current_setting('hubsync.applying', true), '') = 'on' THEN
    RETURN NEW;
  END IF;
  IF TG_OP = 'UPDATE' THEN
    NEW.updated_at := greatest(hs_touch_clock(), OLD.updated_at + interval '1 microsecond');
  ELSE
    NEW.updated_at := hs_touch_clock();
  END IF;
  NEW.updated_by := current_setting('hubsync.node_id');
  RETURN NEW;
END $$;
-- +goose StatementEnd

-- +goose Down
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
DROP FUNCTION IF EXISTS hs_touch_clock();
