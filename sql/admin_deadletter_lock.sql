SELECT pg_advisory_lock(hashtextextended('hubsync.deadletter:' || $1::bigint::text, 0))
