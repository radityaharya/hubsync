INSERT INTO hs_applied_batch (peer, batch_id)
VALUES ($1, $2)
ON CONFLICT DO NOTHING
