-- Whether INSERT ... ON CONFLICT DO UPDATE can differ from "UPDATE the existing
-- rows, INSERT the rest" on this table or any partition or child under it. It can
-- when
--   * a row-level BEFORE INSERT or BEFORE UPDATE trigger exists (the upsert fires
--     the insert trigger for a row that already exists; the split never does, and
--     an update trigger that rewrites the key makes the split insert an extra row),
--   * a row-level AFTER INSERT or AFTER UPDATE trigger of the application exists
--     (the split fires every update before every insert, the upsert fires them in
--     batch order; hubsync's own capture trigger is order-blind and is left out),
--   * a CHECK constraint covers a key column or a generated column, or a key
--     column is a domain (the upsert checks the proposed key, the update never
--     assigns it, so an equal but differently spelled key such as numeric 1.0 and
--     1.00 passes in one only).
-- $1 schema, $2 table.
WITH RECURSIVE root AS (
  SELECT c.oid
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
   WHERE n.nspname = $1 AND c.relname = $2
),
rels(oid) AS (
  SELECT oid FROM root
  UNION
  SELECT i.inhrelid FROM pg_inherits i JOIN rels r ON i.inhparent = r.oid
),
keycols AS (
  SELECT a.attname
    FROM root
    JOIN pg_index i ON i.indrelid = root.oid AND i.indisprimary
    JOIN pg_attribute a ON a.attrelid = root.oid AND a.attnum = ANY (i.indkey::smallint[])
)
SELECT EXISTS (
         SELECT 1
           FROM pg_trigger g
           JOIN rels ON rels.oid = g.tgrelid
           JOIN pg_proc p ON p.oid = g.tgfoid
          WHERE NOT g.tgisinternal AND g.tgenabled <> 'D'
            AND g.tgtype & 1 = 1 AND g.tgtype & (4 | 16) <> 0
            AND (g.tgtype & 2 = 2 OR p.proname <> 'hs_capture_row')
       )
    OR EXISTS (
         SELECT 1
           FROM pg_constraint k
           JOIN rels ON rels.oid = k.conrelid
           JOIN pg_attribute a ON a.attrelid = k.conrelid AND a.attnum = ANY (k.conkey)
          WHERE k.contype = 'c'
            AND (a.attname IN (SELECT attname FROM keycols) OR a.attgenerated <> '')
       )
    OR EXISTS (
         SELECT 1 FROM root
           JOIN pg_index i ON i.indrelid = root.oid AND i.indisprimary
           JOIN pg_attribute a ON a.attrelid = root.oid AND a.attnum = ANY (i.indkey::smallint[])
           JOIN pg_type ty ON ty.oid = a.atttypid
          WHERE ty.typtype = 'd'
       )
