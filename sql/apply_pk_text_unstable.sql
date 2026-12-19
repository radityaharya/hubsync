-- True when a primary-key column of $1.$2 has a type or collation whose jsonb
-- text can represent one equal key value in more than one spelling, also behind
-- a chain of domains: non-pg_catalog types (e.g. citext, custom types),
-- pg_catalog types whose formatting or equality is not canonical in text
-- (timestamp, timestamptz, timetz, float4, float8, money, json, numeric,
-- interval, bytea, bpchar: 'a' = 'a '), composites/ranges/multiranges, arrays (typelem <> 0), and columns
-- with a non-deterministic collation. Apply groups staged rows by the decoded
-- key columns for such tables, not by the key's text.
SELECT coalesce(bool_or(
         b.typnamespace <> 'pg_catalog'::regnamespace
         OR b.typname IN (
           'timestamp', 'timestamptz', 'timetz', 'float4', 'float8',
           'money', 'json', 'numeric', 'interval', 'bytea', 'bpchar'
         )
         OR b.typtype IN ('c', 'r', 'm')
         OR b.typelem <> 0
         OR (
           a.attcollation <> 0
           AND EXISTS (
             SELECT 1 FROM pg_collation col
              WHERE col.oid = a.attcollation
                AND NOT col.collisdeterministic
           )
         )
       ), false)
  FROM pg_index i
  JOIN pg_class c ON c.oid = i.indrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
  JOIN LATERAL unnest(i.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord) ON true
  JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
  JOIN LATERAL (
    WITH RECURSIVE d(typname, typnamespace, typtype, typelem, basetype) AS (
      SELECT y.typname::text, y.typnamespace, y.typtype, y.typelem, y.typbasetype
        FROM pg_type y WHERE y.oid = a.atttypid
      UNION ALL
      SELECT y.typname::text, y.typnamespace, y.typtype, y.typelem, y.typbasetype
        FROM d JOIN pg_type y ON y.oid = d.basetype
       WHERE d.typtype = 'd'
    )
    SELECT d.typname, d.typnamespace, d.typtype, d.typelem FROM d
     WHERE d.typtype <> 'd'
  ) b ON true
 WHERE i.indisprimary
   AND n.nspname = $1
   AND c.relname = $2
   AND k.ord <= i.indnkeyatts
