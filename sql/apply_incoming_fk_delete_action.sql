SELECT EXISTS (
  SELECT 1
    FROM pg_constraint con
    JOIN pg_class c ON c.oid = con.confrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
   WHERE con.contype = 'f'
     AND n.nspname = $1
     AND c.relname = $2
     AND (con.confdeltype IN ('c', 'n', 'd', 'r') OR NOT con.condeferrable)
)
