-- Sessions waiting on the commit-ticket advisory lock, sampled from pg_locks.
SELECT count(*)::bigint
FROM pg_locks
WHERE locktype = 'advisory'
  AND NOT granted
  AND objsubid = 1
  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND classid::bigint = ((hashtext('hubsync.commit_ticket')::bigint >> 32) & 4294967295)
  AND objid::bigint = (hashtext('hubsync.commit_ticket')::bigint & 4294967295)
