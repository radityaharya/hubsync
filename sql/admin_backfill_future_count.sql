SELECT count(*)::bigint
  FROM {{table}} AS t
 WHERE t.{{updated_at_col}} > $1::timestamptz
