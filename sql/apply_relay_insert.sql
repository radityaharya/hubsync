WITH ins AS (
  INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
  SELECT $2, s.origin, s.table_name, s.op, s.pk, s.row_data
    FROM (
      SELECT DISTINCT ON (pk) origin, table_name, op, pk, row_data, commit_no, seq
        FROM hs_stage
       WHERE table_name = $1
       ORDER BY pk, commit_no DESC, seq DESC
    ) s
   ORDER BY s.commit_no, s.seq
  RETURNING pg_column_size(row_data) AS sz
)
SELECT count(*)::bigint, coalesce(sum(sz), 0)::bigint FROM ins
