-- +goose Up
-- +goose StatementBegin
-- Called by the hs_touch trigger on every last-write-wins table.
-- Maintains updated_at and updated_by for local writes; leaves incoming
-- values untouched while the applier runs.
CREATE FUNCTION hs_touch() RETURNS trigger LANGUAGE plpgsql AS $$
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
-- Called by the hs_lww_nodelete trigger on every last-write-wins table.
-- Last-write-wins tables use soft delete (deleted_at); a hard DELETE is only
-- allowed while the loader/applier runs.
CREATE FUNCTION hs_block_lww_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF coalesce(current_setting('hubsync.applying', true), '') = 'on' THEN
    RETURN OLD;
  END IF;
  RAISE EXCEPTION 'hubsync: hard DELETE on last-write-wins table %; use soft delete (deleted_at)', TG_TABLE_NAME
    USING ERRCODE = 'P0001';
END $$;
-- +goose StatementEnd

-- +goose Down
DROP FUNCTION IF EXISTS hs_block_lww_delete();
DROP FUNCTION IF EXISTS hs_touch();
