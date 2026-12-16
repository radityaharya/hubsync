DELETE FROM hs_route r
 WHERE NOT EXISTS (
   SELECT 1
     FROM unnest($1::text[], $2::text[], $3::text[]) AS k(table_name, from_group, to_group)
    WHERE k.table_name = r.table_name
      AND k.from_group = r.from_group
      AND k.to_group = r.to_group
 )
