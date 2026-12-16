EXPLAIN (FORMAT JSON)
SELECT 1
  FROM {{table}} t,
       LATERAL (SELECT to_jsonb(t) AS row_data, NULL::jsonb AS pk, 'I'::text AS op) o
 WHERE ({{filter}})
