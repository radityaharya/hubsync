CREATE TEMP TABLE IF NOT EXISTS hs_stage (
  commit_no bigint, seq bigint, origin text, table_name text,
  op char(1), pk jsonb, row_data jsonb
) ON COMMIT DELETE ROWS;
