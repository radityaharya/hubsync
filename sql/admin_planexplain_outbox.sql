EXPLAIN (FORMAT JSON)
SELECT 1
  FROM hs_outbox o
  LEFT JOIN hs_node og ON og.node_id = o.origin
 WHERE true
   {{predicate}}
