SELECT coalesce(max(version_id), 0)::bigint
  FROM goose_db_version
