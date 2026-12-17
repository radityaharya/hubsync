-- D-037.1: drop staged rows of registered tables that no enabled route sends
-- from the pushing node's group to hub. $1 = pushing node id. Returns the
-- dropped row count per table and channel. Tables that are not registered
-- stay staged so they still fail as bad_batch.
WITH g AS (
  SELECT node_group FROM hs_node WHERE node_id = $1
), d AS (
  DELETE FROM hs_stage s
   WHERE EXISTS (SELECT 1 FROM hs_table t WHERE t.table_name = s.table_name)
     AND NOT EXISTS (
       SELECT 1
         FROM hs_route r, g
        WHERE r.table_name = s.table_name
          AND r.enabled
          AND r.from_group = g.node_group
          AND r.to_group = 'hub')
  RETURNING s.table_name
)
SELECT d.table_name, t.channel, count(*)
  FROM d
  JOIN hs_table t ON t.table_name = d.table_name
 GROUP BY d.table_name, t.channel
 ORDER BY d.table_name
