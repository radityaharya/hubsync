SELECT abs(hashtextextended(pk::text, 0) % $1::bigint)::bigint AS bucket,
       count(*)::bigint AS row_count,
       min(pk::text COLLATE "C") AS key_low,
       max(pk::text COLLATE "C") AS key_high,
       coalesce(md5(string_agg(md5(row_json::text || coalesce(fx_text, '')), '' ORDER BY pk::text COLLATE "C")), '') AS checksum
  FROM (
    SELECT to_jsonb(t) AS row_json,
           hs_fx_text(t)::text AS fx_text,
           (/*pk_expr*/) AS pk
      FROM /*table*/ AS t
      /*where*/
  ) s
 GROUP BY 1
 ORDER BY 1
