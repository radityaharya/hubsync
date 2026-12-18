-- True when a primary-key column of $1.$2 has a type whose jsonb text differs
-- between sessions or nodes for one value (timestamp, timestamptz, float4,
-- float8, money, json), also behind a chain of domains. Apply groups staged
-- rows by the decoded key columns for such tables, not by the key's text.
-- Keep the type list in step with nonCanonicalPKBase in
-- internal/admin/plancheck_eligibility.go.
SELECT coalesce(bool_or(b.typname IN ('timestamp', 'timestamptz', 'float4', 'float8', 'money', 'json')), false)
  FROM pg_index i
  JOIN pg_class c ON c.oid = i.indrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
  JOIN LATERAL unnest(i.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord) ON true
  JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
  JOIN LATERAL (
    WITH RECURSIVE d(typname, typnamespace, typtype, basetype) AS (
      SELECT y.typname::text, y.typnamespace, y.typtype, y.typbasetype
        FROM pg_type y WHERE y.oid = a.atttypid
      UNION ALL
      SELECT y.typname::text, y.typnamespace, y.typtype, y.typbasetype
        FROM d JOIN pg_type y ON y.oid = d.basetype
       WHERE d.typtype = 'd'
    )
    SELECT d.typname FROM d
     WHERE d.typtype <> 'd' AND d.typnamespace = 'pg_catalog'::regnamespace
  ) b ON true
 WHERE i.indisprimary
   AND n.nspname = $1
   AND c.relname = $2
   AND k.ord <= i.indnkeyatts
