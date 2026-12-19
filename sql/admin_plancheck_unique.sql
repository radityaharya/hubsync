-- Secondary unique/exclusion constraints and plain unique indexes (including
-- partial ones) force the sequential apply path (apply_secondary_constraint.sql).
-- A constraint's backing index is reported by the constraint row, so skip it
-- in the index branch to avoid duplicate warnings.
SELECT ns.nspname || '.' || c.relname,
       con.conname,
       CASE con.contype WHEN 'u' THEN 'unique constraint' ELSE 'exclusion constraint' END
  FROM pg_constraint con
  JOIN pg_class c ON c.oid = con.conrelid
  JOIN pg_namespace ns ON ns.oid = c.relnamespace
 WHERE con.contype IN ('u', 'x')
   AND ns.nspname || '.' || c.relname = ANY($1::text[])
UNION ALL
SELECT ns.nspname || '.' || c.relname,
       ic.relname,
       CASE WHEN i.indpred IS NOT NULL THEN 'partial unique index' ELSE 'unique index' END
  FROM pg_index i
  JOIN pg_class c ON c.oid = i.indrelid
  JOIN pg_namespace ns ON ns.oid = c.relnamespace
  JOIN pg_class ic ON ic.oid = i.indexrelid
 WHERE i.indisunique
   AND NOT i.indisprimary
   AND NOT EXISTS (
       SELECT 1
         FROM pg_constraint con
        WHERE con.conindid = i.indexrelid
          AND con.contype IN ('u', 'x')
   )
   AND ns.nspname || '.' || c.relname = ANY($1::text[])
 ORDER BY 1, 2, 3
