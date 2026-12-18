SELECT pg_advisory_xact_lock(hashtextextended('hubsync.deadletter:' || $1::bigint::text, 0))
