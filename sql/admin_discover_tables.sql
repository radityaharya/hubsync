-- Ordinary and partitioned tables of one schema with the facts that decide
-- whether hubsync can replicate them. Partition children are folded into their
-- parent; hubsync control tables, the goose version table and extension
-- members are skipped. $1 = schema name.
SELECT c.relname::text,
       c.relkind::text,
       c.relpersistence::text,
       coalesce((
         SELECT array_agg(a.attname::text ORDER BY k.ord)
           FROM pg_index i
           JOIN LATERAL unnest(i.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord) ON true
           JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
          WHERE i.indrelid = c.oid
            AND i.indisprimary
            AND k.ord <= i.indnkeyatts
       ), ARRAY[]::text[]),
       CASE WHEN c.relkind = 'p'
            THEN (SELECT count(*) FROM pg_inherits h WHERE h.inhparent = c.oid)::int
            ELSE 0 END,
       EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhrelid = c.oid),
       c.relkind = 'r' AND EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhparent = c.oid),
       coalesce((
         SELECT array_agg(a.attname::text ORDER BY a.attnum)
           FROM pg_attribute a
          WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
            AND a.attidentity = 'a'
       ), ARRAY[]::text[]),
       coalesce((
         SELECT array_agg(a.attname::text ORDER BY a.attnum)
           FROM pg_index i
           JOIN LATERAL unnest(i.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord) ON true
           JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
           LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum
          WHERE i.indrelid = c.oid
            AND i.indisprimary
            AND k.ord <= i.indnkeyatts
            AND (a.attidentity = 'd' OR pg_get_expr(d.adbin, d.adrelid) LIKE 'nextval(%')
       ), ARRAY[]::text[]),
       coalesce(s.n_tup_ins, 0)::bigint,
       coalesce(s.n_tup_upd, 0)::bigint
  FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
  LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid
 WHERE n.nspname = $1
   AND c.relkind IN ('r', 'p')
   AND NOT c.relispartition
   AND c.relname NOT LIKE 'hs\_%'
   AND c.relname <> 'goose_db_version'
   AND NOT EXISTS (
         SELECT 1 FROM pg_depend d
          WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e')
 ORDER BY c.relname
