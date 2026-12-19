package sim

import "embed"

//go:embed sql/*.sql
var simSQLFS embed.FS

func mustSimSQL(name string) string {
	b, err := simSQLFS.ReadFile("sql/" + name)
	if err != nil {
		panic("sim: missing sql/" + name + ": " + err.Error())
	}
	return string(b)
}

var (
	invTablesSQL            = mustSimSQL("inv_tables.sql")
	invRoutesSQL            = mustSimSQL("inv_routes.sql")
	invNodeStatusSQL        = mustSimSQL("inv_node_status.sql")
	invActiveNodesSQL       = mustSimSQL("inv_active_nodes.sql")
	invOpenBatchesSQL       = mustSimSQL("inv_open_batches.sql")
	invChannelsMaxCommitSQL = mustSimSQL("inv_channels_max_commit.sql")
	invCursorAckedSQL       = mustSimSQL("inv_cursor_acked.sql")
	invPartitionsSQL        = mustSimSQL("inv_partitions.sql")
	invOldOpenTxSQL         = mustSimSQL("inv_old_open_tx.sql")
	invTxnDaySQL            = mustSimSQL("inv_txn_day.sql")
	invTodaySQL             = mustSimSQL("inv_today.sql")
	invCatalogPKSQL         = mustSimSQL("inv_catalog_pk.sql")
	simConfigVersionSQL     = mustSimSQL("sim_config_version.sql")
	simTriggerCountSQL      = mustSimSQL("sim_trigger_count.sql")
	invAppliedBatchesSQL    = mustSimSQL("inv_applied_batches.sql")
	invSenderBatchSQL       = mustSimSQL("inv_sender_batch.sql")
	invSenderTxnNosSQL      = mustSimSQL("inv_sender_txn_nos.sql")
	invSenderBatchesSQL     = mustSimSQL("inv_sender_batches.sql")
	invConflictLogSQL       = mustSimSQL("inv_conflict_log.sql")
	simTableModesSQL        = mustSimSQL("sim_table_modes.sql")
	invBatchRoutedSQL       = mustSimSQL("inv_batch_routed_count.sql")
	invSenderCursorsSQL     = mustSimSQL("inv_sender_cursors.sql")
)
