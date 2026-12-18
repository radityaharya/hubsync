SELECT EXISTS (
  SELECT 1
    FROM pg_attribute a
    JOIN pg_class c ON c.oid = a.attrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
   WHERE n.nspname = $1
     AND c.relname = $2
     AND a.attname = 'updated_at'
     AND a.attnum > 0
     AND NOT a.attisdropped
)
