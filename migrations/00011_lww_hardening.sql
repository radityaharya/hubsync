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

-- Conflict operability: accepting a losing incoming row records who accepted
-- it and when. Dead letters track pending/replayed/discarded resolution.
ALTER TABLE hs_conflict_log
  ADD COLUMN resolution  text,
  ADD COLUMN resolved_at timestamptz,
  ADD COLUMN resolved_by text;
ALTER TABLE hs_conflict_log
  ADD CONSTRAINT hs_conflict_log_resolution_check
  CHECK (resolution IS NULL OR resolution = 'accepted');

ALTER TABLE hs_dead_letter
  ADD COLUMN status      text NOT NULL DEFAULT 'pending',
  ADD COLUMN resolved_at timestamptz,
  ADD COLUMN resolved_by text;
ALTER TABLE hs_dead_letter
  ADD CONSTRAINT hs_dead_letter_status_check
  CHECK (status IN ('pending', 'replayed', 'discarded'));

-- +goose Down
ALTER TABLE hs_dead_letter DROP CONSTRAINT IF EXISTS hs_dead_letter_status_check;
ALTER TABLE hs_dead_letter
  DROP COLUMN IF EXISTS resolved_by,
  DROP COLUMN IF EXISTS resolved_at,
  DROP COLUMN IF EXISTS status;
ALTER TABLE hs_conflict_log DROP CONSTRAINT IF EXISTS hs_conflict_log_resolution_check;
ALTER TABLE hs_conflict_log
  DROP COLUMN IF EXISTS resolved_by,
  DROP COLUMN IF EXISTS resolved_at,
  DROP COLUMN IF EXISTS resolution;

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
