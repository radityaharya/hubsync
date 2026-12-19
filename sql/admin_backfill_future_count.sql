SELECT count(*)::bigint
  FROM {{table}} AS t
 WHERE (to_jsonb(t)->>'updated_at')::timestamptz > $1::timestamptz
