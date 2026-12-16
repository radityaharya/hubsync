SELECT (SELECT count(*) FROM hs_txn_default) + (SELECT count(*) FROM hs_outbox_default)
