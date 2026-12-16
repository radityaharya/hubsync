SELECT name, setting, coalesce(unit, '')
FROM pg_settings
WHERE name IN (
  'server_version_num',
  'wal_level',
  'max_connections',
  'track_functions',
  'statement_timeout',
  'idle_in_transaction_session_timeout'
)
ORDER BY name
