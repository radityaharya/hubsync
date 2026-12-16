package insight

import sqlfs "hubsync/sql"

var (
	sqlOldestUnsynced      = sqlfs.Must("console_insight_oldest_unsynced.sql")
	sqlFailingSince        = sqlfs.Must("console_insight_failing_since.sql")
	sqlFailedBatches       = sqlfs.Must("console_insight_failed_batches.sql")
	sqlChangesByHour       = sqlfs.Must("console_insight_changes_by_hour.sql")
	sqlChangesByTable      = sqlfs.Must("console_insight_changes_by_table.sql")
	sqlConflicts           = sqlfs.Must("console_insight_conflicts.sql")
	sqlNodeMeta            = sqlfs.Must("console_insight_node_meta.sql")
	sqlRatesIn             = sqlfs.Must("console_insight_rates_in.sql")
	sqlRatesOut            = sqlfs.Must("console_insight_rates_out.sql")
	sqlDBStats             = sqlfs.Must("console_insight_db_stats.sql")
	sqlDBActivity          = sqlfs.Must("console_insight_db_activity.sql")
	sqlHubStorage          = sqlfs.Must("console_insight_hub_storage.sql")
	sqlHasPgStatStatements = sqlfs.Must("console_insight_has_pgss.sql")
	sqlSlowStatements      = sqlfs.Must("console_insight_pg_stat_statements.sql")
)
