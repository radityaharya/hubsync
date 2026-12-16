INSERT INTO hs_dead_letter (batch_id, commit_no, error, rows)
VALUES ($1, $2, $3, $4::jsonb)
