SELECT min(prepared)
FROM pg_prepared_xacts
WHERE database = current_database()
