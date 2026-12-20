-- Whether INSERT ... ON CONFLICT DO UPDATE can differ from "UPDATE the existing
-- rows, INSERT the rest" on this table. It can when
--   * a row-level BEFORE INSERT or BEFORE UPDATE trigger exists (the upsert fires
--     the insert trigger for a row that already exists; the split never does, and
--     an update trigger that rewrites the key makes the split insert an extra row),
--   * a CHECK constraint covers a key column, or a key column is a domain (the
--     upsert checks the proposed key, the update never assigns it, so an equal but
--     differently spelled key such as numeric 1.0 and 1.00 passes in one only).
-- $1 schema, $2 table.
WITH t AS (
  SELECT c.oid, i.indkey::smallint[] AS pk
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    JOIN pg_index i ON i.indrelid = c.oid AND i.indisprimary
   WHERE n.nspname = $1 AND c.relname = $2
)
SELECT EXISTS (
         SELECT 1 FROM pg_trigger g
          WHERE g.tgrelid = t.oid AND NOT g.tgisinternal AND g.tgenabled <> 'D'
            AND g.tgtype & 3 = 3 AND g.tgtype & (4 | 16) <> 0
       )
    OR EXISTS (
         SELECT 1 FROM pg_constraint k
          WHERE k.conrelid = t.oid AND k.contype = 'c' AND k.conkey && t.pk
       )
    OR EXISTS (
         SELECT 1 FROM pg_attribute a JOIN pg_type ty ON ty.oid = a.atttypid
          WHERE a.attrelid = t.oid AND a.attnum = ANY (t.pk) AND ty.typtype = 'd'
       )
  FROM t
