INSERT INTO hs_txn SELECT * FROM hs_txn_default WHERE day = $1::date
