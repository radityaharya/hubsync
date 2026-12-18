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
       -- Only permanent tables in schemas this role can resolve; temp
       -- namespaces belong to individual sessions, and SET CONSTRAINTS fails
       -- with permission denied if another session's pg_temp_N or an unrelated
       -- schema is named.
       AND cl.relpersistence <> 't'
       AND n.nspname !~ '^pg_'
       AND n.nspname <> 'information_schema'
       AND has_schema_privilege(n.oid, 'USAGE')
  LOOP
    EXECUTE format('SET CONSTRAINTS %I.%I IMMEDIATE', c.schema_name, c.constraint_name);
  END LOOP;
  EXECUTE 'SET CONSTRAINTS ALL DEFERRED';
END
$hs$;
