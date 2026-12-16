DO $hs$
DECLARE
  c record;
BEGIN
  FOR c IN
    SELECT n.nspname AS schema_name, con.conname AS constraint_name
      FROM pg_constraint con
      JOIN pg_class cl ON cl.oid = con.conrelid
      JOIN pg_namespace n ON n.oid = cl.relnamespace
     WHERE con.condeferrable
       AND con.contype IN ('f', 'u', 'x')
       AND n.nspname NOT IN ('pg_catalog', 'information_schema')
  LOOP
    EXECUTE format('SET CONSTRAINTS %I.%I IMMEDIATE', c.schema_name, c.constraint_name);
  END LOOP;
  EXECUTE 'SET CONSTRAINTS ALL DEFERRED';
END
$hs$;
