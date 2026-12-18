-- Tables an initial load will replace, read from the spoke's synced config
-- before /v1/load/begin. Mirrors load_tables.sql so the agent can lock every
-- table it will truncate before draining its outbox; load/begin verifies the
-- hub returned no other table.
SELECT DISTINCT r.table_name
  FROM hs_route r
 WHERE r.enabled
   AND (
     (r.from_group = 'hub' AND r.to_group = $1)
     OR (r.from_group = 'store' AND r.to_group = 'store' AND $1 = 'store')
   )
 ORDER BY r.table_name
