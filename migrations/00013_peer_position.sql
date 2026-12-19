-- +goose Up
-- Receiver-side contiguity guard (spec section 8, "Position guard").
--
-- The sender numbers every deliberate cursor reset with an epoch: admin rewind,
-- the snapshot load finish and an operator batch skip bump hs_cursor.epoch, and
-- every batch carries the epoch it was cut under. The receiver keeps, per
-- (peer, channel), the epoch and the to_no it applied last, and refuses a batch
-- that is not the next range of the same epoch. A spoke restored from a backup
-- (or a hub restored by PITR) that re-cuts old commit numbers under new batch
-- ids is therefore rejected loudly instead of overwriting newer rows.
--
-- Every cursor starts in epoch 1. A deliberate reset moves it to hs_next_epoch(),
-- which is time based, so it is above every earlier epoch even when the
-- hs_cursor row was deleted (node reload). A sender restored from a backup comes
-- back with an old epoch and is refused until an operator resets it.

-- +goose StatementBegin
CREATE FUNCTION hs_next_epoch(p_current bigint) RETURNS bigint
LANGUAGE sql VOLATILE AS $$
  SELECT GREATEST(COALESCE(p_current, 0) + 1,
                  (extract(epoch FROM clock_timestamp()) * 1000000)::bigint)
$$;
-- +goose StatementEnd

ALTER TABLE hs_cursor ADD COLUMN epoch bigint NOT NULL DEFAULT 1;
ALTER TABLE hs_batch  ADD COLUMN epoch bigint NOT NULL DEFAULT 1;

CREATE TABLE hs_peer_position (      -- kept by the RECEIVING side
  peer          text NOT NULL,       -- sender node_id ('hub' on an agent)
  channel       text NOT NULL,
  epoch         bigint NOT NULL,
  applied_to_no bigint NOT NULL,     -- to_no of the last batch applied in this epoch
  last_batch_id uuid NOT NULL,
  updated_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (peer, channel)
);

-- +goose Down
DROP TABLE IF EXISTS hs_peer_position;
ALTER TABLE hs_batch  DROP COLUMN IF EXISTS epoch;
ALTER TABLE hs_cursor DROP COLUMN IF EXISTS epoch;
DROP FUNCTION IF EXISTS hs_next_epoch(bigint);
