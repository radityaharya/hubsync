-- Relay of a non-LWW table with a secondary unique or exclusion constraint.
-- Such a table is applied sequentially on the hub because intermediate states
-- matter (for example two rows swapping a unique value). Relay the applied
-- stream in commit/seq order instead of collapsing to the last change per key,
-- so the receiving store's sequential path can replay the same intermediate
-- states.
WITH ins AS (
  INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
  SELECT $2, s.origin, s.table_name, s.op, s.pk, s.row_data
    FROM hs_stage s
   WHERE s.table_name = $1
   ORDER BY s.commit_no, s.seq
  RETURNING pg_column_size(row_data) AS sz
)
SELECT count(*)::bigint, coalesce(sum(sz), 0)::bigint FROM ins
