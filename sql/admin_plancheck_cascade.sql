SELECT child_ns.nspname || '.' || child.relname,
       parent_ns.nspname || '.' || parent.relname,
       con.conname
  FROM pg_constraint con
  JOIN pg_class parent ON parent.oid = con.confrelid
  JOIN pg_namespace parent_ns ON parent_ns.oid = parent.relnamespace
  JOIN pg_class child ON child.oid = con.conrelid
  JOIN pg_namespace child_ns ON child_ns.oid = child.relnamespace
 WHERE con.contype = 'f'
   AND con.confupdtype = 'c'
   AND child_ns.nspname || '.' || child.relname = ANY($1::text[])
   AND EXISTS (
     SELECT 1
       FROM pg_index i
       JOIN LATERAL unnest(i.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord) ON true
      WHERE i.indrelid = con.conrelid
        AND i.indisprimary
        AND k.ord <= i.indnkeyatts
        AND k.attnum = ANY (con.conkey)
   )
 ORDER BY 1, 2, 3
