-- The key columns with their declared types and non-default collations: the
-- staged key is decoded with them alone, since populating the whole row would
-- run every other column's domain checks on NULLs, and a bare type would lose a
-- nondeterministic collation that decides which spellings are one key.
SELECT a.attname,
       format_type(a.atttypid, a.atttypmod)
       || CASE WHEN a.attcollation <> 0
                 AND a.attcollation <> (SELECT t.typcollation FROM pg_type t WHERE t.oid = a.atttypid)
               THEN (SELECT ' COLLATE ' || quote_ident(cn.nspname) || '.' || quote_ident(co.collname)
                       FROM pg_collation co JOIN pg_namespace cn ON cn.oid = co.collnamespace
                      WHERE co.oid = a.attcollation)
               ELSE '' END
  FROM pg_index i
  JOIN pg_class c ON c.oid = i.indrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
  JOIN LATERAL unnest(i.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord) ON true
  JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
 WHERE i.indisprimary
   AND k.ord <= i.indnkeyatts
   AND n.nspname = $1
   AND c.relname = $2
 ORDER BY k.ord
