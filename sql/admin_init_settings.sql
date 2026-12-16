-- Applies the database-level capture settings for the current database. The
-- values are read from transaction-local hubsync.init_* settings so no value
-- is interpolated into SQL text.
DO $$
DECLARE
  db_name text := current_database();
BEGIN
  EXECUTE format('ALTER DATABASE %I SET hubsync.node_id = %L',
                 db_name, current_setting('hubsync.init_node_id'));
  EXECUTE format('ALTER DATABASE %I SET hubsync.max_txn_rows = %L',
                 db_name, current_setting('hubsync.init_max_txn_rows'));
  EXECUTE format('ALTER DATABASE %I SET hubsync.cross_channel = %L',
                 db_name, current_setting('hubsync.init_cross_channel'));
END $$;
