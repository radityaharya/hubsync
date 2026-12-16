SELECT table_name
  FROM (
    SELECT DISTINCT ON (table_name) table_name, commit_no, seq
      FROM hs_stage
     ORDER BY table_name, commit_no, seq
  ) s
 ORDER BY commit_no, seq
