INSERT INTO hs_outbox SELECT * FROM hs_outbox_default WHERE day = $1::date
