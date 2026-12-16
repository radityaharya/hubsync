-- Returns true when every column of the table can use the statement-mode
-- UPDATE change filter n IS DISTINCT FROM o. A column qualifies when its type
-- (after unwrapping domains to base types) has a default btree equality
-- operator in pg_opclass, or is an array, composite, enum or range whose
-- element/subtype qualifies, and its collation is deterministic. User-defined
-- base types (for example citext, whose equality is case-insensitive while the
-- JSONB comparison is case-sensitive) and interval (where 1 day = 24 hours but
-- the stored value and JSONB text differ) fall back to
-- to_jsonb(n) IS DISTINCT FROM to_jsonb(o). A range serialises as text, so a
-- range whose subtype is numeric, float4/float8 or jsonb also falls back:
-- equal bounds such as 1.0 and 1.00 print differently inside the range text.
WITH RECURSIVE
btree AS (
  SELECT oid FROM pg_am WHERE amname = 'btree'
),
cols AS (
  SELECT a.atttypid AS typid, a.attcollation AS collid
    FROM pg_attribute a
    JOIN pg_class c ON c.oid = a.attrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
   WHERE n.nspname = $1
     AND c.relname = $2
     AND a.attnum > 0
     AND NOT a.attisdropped
),
reach(typid, collid, path, in_range) AS (
  SELECT typid, collid, ARRAY[typid], false FROM cols
  UNION ALL
  SELECT n.typid, n.collid, r.path || n.typid, n.in_range
    FROM reach r
    JOIN pg_type t ON t.oid = r.typid
    CROSS JOIN LATERAL (
      SELECT t.typbasetype AS typid, r.collid AS collid, r.in_range
       WHERE t.typtype = 'd' AND t.typbasetype <> 0
      UNION ALL
      SELECT t.typelem, r.collid, r.in_range
       WHERE t.typtype = 'b' AND t.typcategory = 'A' AND t.typelem <> 0
      UNION ALL
      SELECT a.atttypid, a.attcollation, r.in_range
        FROM pg_class c
        JOIN pg_attribute a ON a.attrelid = c.oid
       WHERE t.typtype = 'c' AND c.oid = t.typrelid AND c.relkind = 'c'
         AND a.attnum > 0 AND NOT a.attisdropped
      UNION ALL
      SELECT rg.rngsubtype,
             CASE WHEN rg.rngcollation <> 0 THEN rg.rngcollation ELSE r.collid END,
             true
        FROM pg_range rg
       WHERE (t.typtype = 'r' AND rg.rngtypid = t.oid)
          OR (t.typtype = 'm' AND rg.rngmultitypid = t.oid)
    ) n
   WHERE n.typid <> 0
     AND NOT (n.typid = ANY (r.path))
)
SELECT NOT EXISTS (
  SELECT 1
    FROM reach r
    JOIN pg_type t ON t.oid = r.typid
    LEFT JOIN pg_collation col ON col.oid = r.collid
   WHERE
     (r.collid <> 0 AND (col.oid IS NULL OR NOT col.collisdeterministic))
     OR (r.in_range
         AND t.typnamespace = 'pg_catalog'::regnamespace
         AND t.typname IN ('numeric', 'float4', 'float8', 'jsonb'))
     OR (t.typtype = 'r' AND EXISTS (
           SELECT 1 FROM pg_range rg
             LEFT JOIN pg_collation rc ON rc.oid = rg.rngcollation
            WHERE rg.rngtypid = t.oid
              AND rg.rngcollation <> 0
              AND (rc.oid IS NULL OR NOT rc.collisdeterministic)))
     OR (t.typtype = 'm' AND EXISTS (
           SELECT 1 FROM pg_range rg
             LEFT JOIN pg_collation rc ON rc.oid = rg.rngcollation
            WHERE rg.rngmultitypid = t.oid
              AND rg.rngcollation <> 0
              AND (rc.oid IS NULL OR NOT rc.collisdeterministic)))
     OR (t.typtype = 'b' AND t.typcategory = 'A' AND NOT EXISTS (
           SELECT 1
             FROM pg_opclass oc
             JOIN pg_type ot ON ot.oid = oc.opcintype
            WHERE oc.opcmethod = (SELECT oid FROM btree)
              AND oc.opcdefault
              AND ot.typname = 'anyarray'
              AND ot.typnamespace = 'pg_catalog'::regnamespace))
     OR (t.typtype = 'e' AND NOT EXISTS (
           SELECT 1
             FROM pg_opclass oc
             JOIN pg_type ot ON ot.oid = oc.opcintype
            WHERE oc.opcmethod = (SELECT oid FROM btree)
              AND oc.opcdefault
              AND ot.typname = 'anyenum'
              AND ot.typnamespace = 'pg_catalog'::regnamespace))
     OR (t.typtype = 'r' AND NOT EXISTS (
           SELECT 1
             FROM pg_opclass oc
             JOIN pg_type ot ON ot.oid = oc.opcintype
            WHERE oc.opcmethod = (SELECT oid FROM btree)
              AND oc.opcdefault
              AND ot.typname = 'anyrange'
              AND ot.typnamespace = 'pg_catalog'::regnamespace))
     OR (t.typtype = 'm' AND NOT EXISTS (
           SELECT 1
             FROM pg_opclass oc
             JOIN pg_type ot ON ot.oid = oc.opcintype
            WHERE oc.opcmethod = (SELECT oid FROM btree)
              AND oc.opcdefault
              AND ot.typname = 'anymultirange'
              AND ot.typnamespace = 'pg_catalog'::regnamespace))
     OR (t.typtype = 'b' AND t.typcategory <> 'A' AND NOT (
           t.oid < 16384
           AND t.typnamespace = 'pg_catalog'::regnamespace
           AND t.typname <> 'interval'
           AND (EXISTS (
                  SELECT 1 FROM pg_opclass oc
                   WHERE oc.opcmethod = (SELECT oid FROM btree)
                     AND oc.opcdefault
                     AND oc.opcintype = t.oid)
                OR EXISTS (
                  SELECT 1
                    FROM pg_cast pc
                    JOIN pg_type tt ON tt.oid = pc.casttarget
                    JOIN pg_opclass oc ON oc.opcintype = tt.oid
                    JOIN btree b ON b.oid = oc.opcmethod
                   WHERE pc.castsource = t.oid
                     AND pc.castmethod = 'b'
                     AND pc.castcontext = 'i'
                     AND tt.oid < 16384
                     AND tt.typnamespace = 'pg_catalog'::regnamespace
                     AND oc.opcdefault
                     AND tt.typname <> 'interval'))))
     OR t.typtype NOT IN ('b', 'd', 'e', 'c', 'r', 'm')
)
