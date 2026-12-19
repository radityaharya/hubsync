EXPLAIN (FORMAT JSON)
SELECT 1
  FROM {{table}} t,
       LATERAL (SELECT to_jsonb(t) AS row_data, {{pk_expr}} AS pk, 'I'::text AS op) o
 WHERE ({{filter}})
