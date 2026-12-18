SELECT pg_advisory_unlock(hashtextextended('hubsync.deadletter:' || $1::bigint::text, 0))
