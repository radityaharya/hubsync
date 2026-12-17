SELECT pk_text, row_md5
  FROM (
    SELECT pk::text AS pk_text,
           md5(row_json::text || coalesce(fx_text, '')) AS row_md5
      FROM (
        SELECT to_jsonb(t) AS row_json,
               hs_fx_text(t)::text AS fx_text,
               (/*pk_expr*/) AS pk
          FROM /*table*/ AS t
          /*where*/
      ) s
  ) k
 WHERE abs(hashtextextended(pk_text, 0) % $1::bigint) = $2::bigint
   AND ($3::text IS NULL OR pk_text COLLATE "C" > $3)
 ORDER BY pk_text COLLATE "C"
 LIMIT $4
