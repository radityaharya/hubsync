WITH ins AS (
  INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
  VALUES ($1, $2, $3, $4, $5::jsonb, $6::jsonb)
  RETURNING pg_column_size(row_data) AS sz
)
SELECT coalesce(sum(sz), 0)::bigint FROM ins
