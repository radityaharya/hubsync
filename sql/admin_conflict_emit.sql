INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
VALUES ($1, $2, $3, $4, $5::jsonb, $6::jsonb)
