SELECT id,
       at,
       batch_id,
       commit_no,
       error,
       jsonb_array_length(rows)::int AS row_count
FROM hs_dead_letter
ORDER BY id DESC
LIMIT $1
