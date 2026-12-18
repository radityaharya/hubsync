-- lock_timeout bounds only LOCK TABLE acquisition; later TRUNCATE, COPY and
-- deferred constraint checks in the load transaction must not fail with 55P03.
SET LOCAL lock_timeout = 0
