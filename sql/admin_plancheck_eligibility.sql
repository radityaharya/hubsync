-- Facts behind the D-035 table eligibility warnings for the tables in
-- $1 (schema names) and $2 (relation names), position by position. A table
-- that does not exist returns no row. Persistence, partition and inheritance
-- use the same catalog columns as admin_discover_tables.sql. For every primary
-- key column (in key order) the declared type as format_type prints it and the
-- pg_catalog base type name behind any chain of domains ('' when the base type
-- is not in pg_catalog).
SELECT n.nspname::text || '.' || c.relname::text,
       c.relkind::text,
       c.relpersistence::text,
       c.relispartition,
       c.relkind = 'r' AND EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhparent = c.oid),
       coalesce((
         SELECT array_agg(pn.nspname::text || '.' || pc.relname::text ORDER BY h.inhseqno)
           FROM pg_inherits h
           JOIN pg_class pc ON pc.oid = h.inhparent
           JOIN pg_namespace pn ON pn.oid = pc.relnamespace
          WHERE h.inhrelid = c.oid
       ), ARRAY[]::text[]),
       coalesce(pk.cols, ARRAY[]::text[]),
       coalesce(pk.types, ARRAY[]::text[]),
       coalesce(pk.bases, ARRAY[]::text[])
  FROM unnest($1::text[], $2::text[]) AS t(schema_name, table_name)
  JOIN pg_namespace n ON n.nspname = t.schema_name
  JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = t.table_name
  LEFT JOIN LATERAL (
    SELECT array_agg(a.attname::text ORDER BY k.ord) AS cols,
           array_agg(format_type(a.atttypid, a.atttypmod) ORDER BY k.ord) AS types,
           array_agg(coalesce(b.typname, '') ORDER BY k.ord) AS bases
      FROM pg_index i
      JOIN LATERAL unnest(i.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord) ON true
      JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
      LEFT JOIN LATERAL (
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
     WHERE i.indrelid = c.oid
       AND i.indisprimary
       AND k.ord <= i.indnkeyatts
  ) pk ON true
 ORDER BY 1
