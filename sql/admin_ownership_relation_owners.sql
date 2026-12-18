SELECT t.table_name,
       coalesce(pg_get_userbyid(c.relowner), '')
  FROM unnest($1::text[]) AS t(table_name)
  LEFT JOIN pg_class c ON c.oid = to_regclass(t.table_name)
 ORDER BY t.table_name
