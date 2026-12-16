SELECT set_config('hubsync.init_node_id', $1, true),
       set_config('hubsync.init_max_txn_rows', $2, true),
       set_config('hubsync.init_cross_channel', $3, true)
