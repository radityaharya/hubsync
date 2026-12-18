-- Foreign keys that rewrite referencing columns of a statement-mode child
-- through a primary-key column. ON UPDATE CASCADE/SET NULL/SET DEFAULT and
-- ON DELETE SET NULL/SET DEFAULT all run an UPDATE on the child; ON DELETE
-- SET NULL/SET DEFAULT with a column list only touches the listed columns.
-- ON DELETE CASCADE deletes child rows (captured as deletes, not key changes).
-- confdelsetcols exists only from PostgreSQL 15, so read it through to_jsonb
-- to keep this query working on 14 as well.
SELECT child_ns.nspname || '.' || child.relname,
       parent_ns.nspname || '.' || parent.relname,
       con.conname,
       a.action::text
  FROM pg_constraint con
  JOIN pg_class parent ON parent.oid = con.confrelid
  JOIN pg_namespace parent_ns ON parent_ns.oid = parent.relnamespace
  JOIN pg_class child ON child.oid = con.conrelid
  JOIN pg_namespace child_ns ON child_ns.oid = child.relnamespace
  CROSS JOIN LATERAL (
    SELECT CASE
             WHEN jsonb_typeof(to_jsonb(con)->'confdelsetcols') = 'array'
               THEN ARRAY(SELECT e::smallint FROM jsonb_array_elements_text(to_jsonb(con)->'confdelsetcols') AS e)
             ELSE con.conkey
           END AS cols
  ) AS del
  CROSS JOIN LATERAL (
    VALUES
      ('ON UPDATE CASCADE', con.confupdtype = 'c', con.conkey),
      ('ON UPDATE SET NULL', con.confupdtype = 'n', con.conkey),
      ('ON UPDATE SET DEFAULT', con.confupdtype = 'd', con.conkey),
      ('ON DELETE SET NULL', con.confdeltype = 'n', del.cols),
      ('ON DELETE SET DEFAULT', con.confdeltype = 'd', del.cols)
  ) AS a(action, applies, cols)
 WHERE con.contype = 'f'
   AND a.applies
   AND child_ns.nspname || '.' || child.relname = ANY($1::text[])
   AND EXISTS (
     SELECT 1
       FROM pg_index i
       JOIN LATERAL unnest(i.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord) ON true
      WHERE i.indrelid = con.conrelid
        AND i.indisprimary
        AND k.ord <= i.indnkeyatts
        AND k.attnum = ANY (a.cols)
   )
 ORDER BY 1, 2, 3, 4
